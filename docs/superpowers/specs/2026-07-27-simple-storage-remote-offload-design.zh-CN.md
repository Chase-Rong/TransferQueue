# SimpleStorage NAS 远端层设计

**日期：** 2026-07-27

**状态：** 待书面审阅

**范围：** TransferQueue `SimpleStorage` 后端

## 1. 背景与目标

TransferQueue 当前有三种存储后端。`MooncakeStore` 和 `Yuanrong` 可以将数据移出 DRAM，而 `SimpleStorage` 目前仅使用 DRAM。目标是为 `SimpleStorage` 增加可选的、基于 NAS 的远端层，使其对外可观察的数据行为与 Mooncake 的 SSD 卸载模式保持可比。

本设计对齐的是行为，而不是复用 Mooncake 实现或增加 Mooncake 依赖。远端存储是由所有 StorageUnit 节点共享挂载的 NAS 上的 POSIX 文件系统。

现有公开的 `put`、`get`、`clear` 和 checkpoint API 继续作为集成边界。Controller 元数据不暴露数据当前所在的层。

## 2. 已确定事项与非目标

### 已确定事项

- 默认关闭远端存储。
- 每个 `SimpleStorageUnit` 在共享 NAS 根目录下拥有独立的逻辑目录。
- 逻辑存储 key 和卸载单位是 `(global_index, field)`。
- 默认采用异步且无损的卸载。
- DRAM 水位使用显式的逻辑字节预算，与现有的样本数上限分离。
- 卸载使用记录级 LRU；成功的 `put` 和 `get` 会刷新记录的访问时间。
- NAS 读取使用临时 DRAM 缓冲；第一版不会将数据自动回迁到 DRAM。
- 已驻留在 NAS 的记录直接在 NAS 上更新，不先回迁到 DRAM。
- checkpoint 包含两层中的完整逻辑数据集。
- 第一版不在重启后恢复旧的 NAS 命名空间。

### 非目标

- 复用 Mooncake 的 C++ `FileStorage`、master、replica、heartbeat 或 Transfer Engine 代码。
- 集中式卸载服务或跨节点数据平面协议。
- 命中后回迁、基于访问频率的准入，或其他高级缓存策略。
- 可在重启后持久恢复的远端数据库。
- GPU/NPU 专用的 zero-copy 路径。

## 3. 术语

本规格使用以下简单术语：

- **记录：** 一个 `(global_index, field)` 值。
- **DRAM 层：** 现有的 SimpleStorage 内存数据。
- **NAS 层：** 远端数据文件及其内存索引。
- **运行命名空间：** 某次 TransferQueue 运行及某个 StorageUnit rank 专属的唯一目录。

配置、API 或用户文档不暴露其他存储布局概念。文件轮换和文件整理属于实现细节。

## 4. 配置

拟议配置如下：

```yaml
backend:
  SimpleStorage:
    total_storage_size: null       # 现有的样本数上限
    num_data_storage_units: 2
    offload:
      enabled: false
      storage_path: null           # 启用时必填
      memory_capacity_bytes: null  # 启用时必填；所有 StorageUnit 合计
      eviction_high_watermark_ratio: 0.9
      eviction_ratio: 0.1
      promotion_on_hit: false
```

当 `enabled` 为 false 时，现有 SimpleStorage 行为和容量语义保持不变。启用后：

- `storage_path` 必须是所有 StorageUnit 节点都挂载在相同绝对路径上的、已存在且可写的路径。
- Bootstrap 使用当前后端相同的放置和路由模型，将 `memory_capacity_bytes` 分配到各 StorageUnit。
- `total_storage_size` 继续统计唯一样本数，不转换为字节数。
- 第一版明确将 `promotion_on_hit` 设为 false，并为后续扩展保留该配置。
- 队列大小、重试退避和文件组织阈值第一版使用内部常量，不增加面向用户的配置项。

假定 NAS 挂载提供常规 POSIX 语义，包括同目录原子 rename、close/flush 后可见，以及可靠的写后读。

## 5. 架构

```text
AsyncSimpleStorageManager
          | ZMQ
          v
SimpleStorageUnit
   |-- DRAM 记录
   |-- 记录索引、LRU 和字节计量
   |-- NAS 数据文件
   |-- NAS 索引
   `-- 后台 NAS 写入器
```

每个 StorageUnit 创建类似如下的命名空间：

```text
{storage_path}/{run_namespace}/storage-unit-{rank}/
```

命名空间对当前运行唯一。多个 StorageUnit 可以共享 NAS 根目录，但不共享索引或文件。

### DRAM 记录状态

每条驻留记录保存其值、逻辑字节大小、访问时间戳以及单调递增的版本号。StorageUnit 维护 `resident_logical_bytes`，其值是所有记录计量大小之和。

计量大小是规范序列化 payload 大小加固定的记录元数据预留。这是确定性的逻辑预算，并不承诺等同于进程 RSS：Python 分配器行为、Tensor 分配器开销和 ZMQ 缓冲区只通过现有 RSS 指标观测。同一个逻辑大小也用于远端容量计量；NAS 的实际物理占用单独报告。

如果某个值无法通过现有支持的序列化路径编码，则在该记录可见之前拒绝此次 put。

### NAS 数据与索引

NAS 数据按 field 批量写入可追加的数据文件。内存中的 NAS 索引将每条记录映射到当前文件位置、长度、版本号和校验和。更新时追加新版本；旧的物理记录可以保留到远端文件整理时再处理。

只有 payload 写入成功后才发布数据。失败或未完成的写入不会出现在索引中，也不能被 get 返回。

远端文件整理会移除旧版本和已删除记录。整理可以异步运行；旧的物理字节在逻辑上永远不可见。如果在文件整理释放空间之前 NAS 物理容量耗尽，新写入遵循与其他 NAS 故障相同的背压规则。

### 后台写入器

现有 ZMQ worker 仍是串行请求路径。每个 StorageUnit 有一个后台写入器，消费有界队列并执行 NAS I/O。共享状态通过锁和版本检查保护。每条记录最多保留一个活动写入任务；重复任务会合并或取消。

## 6. 核心数据流

### 6.1 Put

StorageUnit 对请求中的每个 `(global_index, field)` 进行分类。

- 新记录写入 DRAM。
- DRAM 记录在 DRAM 中覆盖写入，并获得新版本号。
- NAS 记录通过追加新的 NAS 值并发布新的索引项来更新；不会回迁到 DRAM。
- 如果一个 batch 中所有记录状态相同，则使用 batch 快速路径。
- 如果状态混合，则将请求拆成 DRAM 和 NAS 子 batch，再合并结果。

Storage manager 只有在所有目标 StorageUnit 完成 put 后，才向 Controller 报告成功。每条记录具备原子性；不承诺跨记录或跨 StorageUnit 的事务。

### 6.2 Get

请求拆分为 DRAM 记录和 NAS 记录。DRAM 值直接读取。NAS 值批量获取，通过临时 DRAM 缓冲解码，并在组装响应后释放。结果按原始 `global_indexes` 和 field 顺序合并。第一版中，NAS 命中不会改变数据驻留层。

成功读取会刷新所请求记录的访问时间戳。

### 6.3 异步卸载

当 `resident_logical_bytes` 超过高水位时，写入器按最早访问时间选择符合条件的 DRAM 记录。正在执行 put、get、clear 或其他写入任务的记录不作为候选。

候选记录按 field 分组并批量写入 NAS。某条记录的所有 payload 写入完成后更新索引。随后写入器检查记录版本是否仍未变化；只有版本未变化时，才可以从 DRAM 删除该记录并从 `resident_logical_bytes` 中扣除其大小。

每轮目标至少释放以下字节数，具体受可用候选记录限制：

```text
max(current_usage - high_watermark * capacity,
    eviction_ratio * capacity)
```

### 6.4 Clear

Clear 使指定样本的所有 field 对应的 DRAM 记录和 NAS 索引项失效。同时使待处理写入的版本失效，避免旧的异步结果让已删除记录重新出现。物理文件清理可以在逻辑失效后异步重试。

缺失记录的 clear 仍然幂等。只有所有目标 StorageUnit 的逻辑失效都成功后，Controller 才可以释放 global index。

## 7. 并发与失败语义

### 版本顺序

每个后台写入任务携带其入队时观察到的版本号。较新的 put 或 clear 会使旧结果失效。旧结果可以从 NAS 清理，但不能替换当前索引项，也不能删除更新后的 DRAM 值。

### Put 和 NAS 故障

- 新记录或 DRAM 写入失败时，之前的状态保持不变。
- NAS 更新失败时，之前的 NAS 版本仍可读取，并且此次 put 失败。
- 一个 batch 可能已经产生部分物理写入，但只有成功的记录会被发布；除非所有目标 StorageUnit 报告成功，否则 Controller 不会收到通知。已经成功发布的记录仍然有效，可以安全地被重试覆盖。

### Get 故障

NAS I/O 错误、索引指向的文件缺失、校验和失败以及大小不匹配都会作为存储错误返回，不转换为 `None` 或空值。

### 队列、容量与背压

卸载失败不会强制删除唯一副本。队列饱和可能使逻辑 DRAM 使用量暂时超过高水位，但不能超过 `memory_capacity_bytes` 硬上限。达到硬上限后，put 等待有限时间，随后返回容量/背压错误。

### Clear 与索引复用

当前 manager 只记录分片 clear 异常而不向上抛出的行为，不足以支持远端层。逻辑 clear 失败必须向上传播，避免 Controller 释放仍可能可见的 index。物理文件删除失败则在记录已逻辑不可见后单独重试。

### 生命周期

正常关闭时，系统停止接收请求、停止写入器、等待或取消在途任务，并在销毁 Ray actor 之前移除当前运行命名空间。初始化不会扫描旧命名空间。崩溃后遗留的孤儿命名空间不在恢复契约内，后续可以通过独立的清理工具处理。

## 8. 完整 checkpoint 语义

Checkpoint 无论记录位于哪一层，都包含全部逻辑记录。

1. StorageUnit 建立快照屏障，暂停 put/clear 和新的卸载调度，并等待当前 NAS 写入完成。
2. 直接读取 DRAM 记录，批量读取 NAS 记录。
3. 将完整逻辑数据集流式写入独立的 checkpoint 格式，其中包含类型信息、长度、版本号和校验和。
4. Checkpoint 不依赖原 NAS 路径、文件偏移或运行命名空间。
5. 加载时构建临时恢复状态，按当前 DRAM 预算恢复记录，并将超出预算的记录写入当前 NAS 命名空间。只有所有记录及远端写入成功后，临时状态才替换当前状态。
6. 只有所有远端写入完成后 load 才返回成功。任何读取、序列化或写入失败都会使 checkpoint 操作失败、清理临时输出，并保留加载前的状态。

## 9. 可观测性

保留现有 SimpleStorage 指标。远端层增加：

- DRAM 驻留逻辑字节数；
- 当前远端逻辑字节数；
- 尽力统计的远端物理字节数；
- 待处理和在途卸载记录数；
- 卸载成功、失败和重试次数；
- 远端读取次数和字节数；
- 背压次数和等待时间；
- 当前 DRAM 和 NAS 记录数。

日志包含 StorageUnit、batch 大小、字节数、重试次数和失败原因，但不包含 payload 内容。

## 10. 验证与验收测试

### 远端文件行为

- field 批量写入/读取；
- 更新版本顺序；
- 使用临时文件和 rename 原子发布；
- 过时版本抑制；
- 幂等 clear 和删除后的逻辑失效；
- 注入 I/O 故障、校验和故障以及磁盘空间不足；
- StorageUnit 命名空间隔离。

### 分层行为

- 高水位触发和逻辑字节计量；
- 记录级 LRU 选择；
- 新记录、DRAM 记录和 NAS 记录的更新路径；
- 同层快速路径和混合层回退；
- NAS get 后不回迁；
- 卸载与 put、get、clear 之间的竞争；
- 有界队列、重试和硬上限背压。

### Manager 与 Controller 行为

- 混合 DRAM/NAS get 保持顺序和类型；
- field 批量更新不执行逐 sample 的读-改-写；
- 只有 put 成功后 Controller 才收到通知；
- clear 后立即复用 global index 不会暴露旧 NAS 数据；
- clear 失败阻止 index 提前释放。

### 端到端行为

- offload 关闭时所有现有测试通过；
- 极小 DRAM 预算下触发卸载后数据仍可读取；
- 复杂 tensor、nested tensor、NumPy 和非 tensor 数据往返一致；
- NAS 故障及恢复产生背压而不是数据丢失；
- 混合层完整 checkpoint 可以在不同 NAS 路径下恢复；
- 多个 StorageUnit 共享 NAS 根目录时不发生命名空间冲突。

测试使用临时 POSIX 目录和确定性的时钟/事件，而不是固定 sleep。另可设置一个单独门控的集成测试，可使用真实共享 NAS 挂载验证部署前提。

性能测量覆盖按 field 批量读写放大、卸载队列吞吐量、NAS 尾延迟，以及逻辑字节与 RSS 的行为差异。性能不要求达到 Mooncake 的水平；验收重点是数据正确性和默认模式兼容性。

## 11. 与 Mooncake 行为的对比

对比目标是 TransferQueue 预期的 Mooncake `offload-on-evict` 行为，而不是 Mooncake 内部 master 的实现。

可对比的行为：

- field 级逻辑 key 和透明的 `put/get/clear` API；
- 内存压力下的异步转移；
- 非 force 模式下卸载无法进行时不丢数据；
- 第一版远端 get 不自动回迁；
- batch 结果保持请求顺序和类型；
- TransferQueue 层不保证重启恢复。

有意保留的实现差异：

- Mooncake 使用远端卸载 client 及其传输协议；SimpleStorage 使用共享 POSIX NAS 挂载；
- Mooncake 的控制面负责副本和容量管理；SimpleStorage 自己负责逻辑字节计量和写入队列；
- Mooncake 原生 client 处理已有远端 KV 的驻留位置；SimpleStorage 的分层路径直接更新 NAS 记录；
- SimpleStorage 保留现有的样本数容量上限。

Mooncake master 的淘汰策略、副本引用计数、租约、heartbeat 和 Transfer Engine 细节属于内部实现，不属于 SimpleStorage 的行为契约。

## 12. 后续扩展

- 命中后回迁及其准入策略；
- 重启恢复和持久化 NAS 元数据；
- 更高级的远端文件组织或整理策略；
- 可配置的队列/重试/清理参数；
- 从共享 NAS 扩展到分布式远端存储。
