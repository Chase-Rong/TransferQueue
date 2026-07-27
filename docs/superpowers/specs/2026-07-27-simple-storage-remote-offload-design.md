# SimpleStorage NAS Remote Tier Design

**Date:** 2026-07-27

**Status:** Draft for written review

**Scope:** TransferQueue `SimpleStorage` backend

## 1. Background and goals

TransferQueue currently has three storage backends. `MooncakeStore` and
`Yuanrong` can move data out of DRAM, while `SimpleStorage` is DRAM-only.
The goal is to add an optional NAS-backed remote tier to `SimpleStorage` and
make the externally observable data behavior comparable to Mooncake's
SSD-offload mode.

The design aligns behavior rather than reusing Mooncake implementation or
adding a Mooncake dependency. The remote storage is a POSIX filesystem on a
NAS mount shared by all StorageUnit nodes.

The existing public `put`, `get`, `clear`, and checkpoint APIs remain the
integration boundary. Controller metadata does not expose the current tier.

## 2. Decisions and non-goals

### Decisions

- Remote storage is disabled by default.
- Each `SimpleStorageUnit` owns an independent logical directory below the
  shared NAS root.
- The logical storage key and eviction unit is
  `(global_index, field)`.
- Offload is asynchronous and lossless by default.
- DRAM watermarks use an explicit logical byte budget, separate from the
  existing sample-count limit.
- Eviction uses record-level LRU. Successful `put` and `get` refresh the
  record's access time.
- NAS reads use a temporary DRAM buffer and do not promote data back to DRAM
  in the first version.
- A remote-resident record is updated directly on NAS; it is not first
  promoted to DRAM.
- Checkpoints include the complete logical dataset from both tiers.
- The first version does not recover old NAS namespaces after restart.

### Non-goals

- Reusing Mooncake's C++ `FileStorage`, master, replica, heartbeat, or
  Transfer Engine code.
- A centralized offload service or cross-node data-plane protocol.
- Promotion-on-hit, frequency-based admission, or other advanced cache
  policies.
- A restart-persistent remote database.
- GPU/NPU-specific zero-copy paths.

## 3. Terminology

This specification uses plain terms:

- **Record:** one `(global_index, field)` value.
- **DRAM tier:** the existing in-memory SimpleStorage data.
- **NAS tier:** remote data files and their in-memory index.
- **Run namespace:** a unique directory for one TransferQueue run and one
  StorageUnit rank.

No additional storage-layout concept is exposed in configuration, APIs, or
user documentation. File rotation and file reorganization are implementation
details.

## 4. Configuration

The proposed configuration is:

```yaml
backend:
  SimpleStorage:
    total_storage_size: null       # existing sample-count limit
    num_data_storage_units: 2
    offload:
      enabled: false
      storage_path: null           # required when enabled
      memory_capacity_bytes: null  # required when enabled; total across units
      eviction_high_watermark_ratio: 0.9
      eviction_ratio: 0.1
      promotion_on_hit: false
```

When `enabled` is false, existing SimpleStorage behavior and capacity
semantics are unchanged. When enabled:

- `storage_path` must be an existing, writable path mounted at the same
  absolute location on every StorageUnit node.
- The bootstrap divides `memory_capacity_bytes` across StorageUnits using the
  same placement and routing model as the current backend.
- `total_storage_size` continues to count unique samples; it is not converted
  to bytes.
- `promotion_on_hit` is explicitly false in the first version and is reserved
  for a later extension.
- Queue size, retry backoff, and file-organization thresholds are internal
  constants initially, not additional user-facing knobs.

The NAS mount is assumed to provide ordinary POSIX behavior, including
same-directory atomic rename, visibility after close/flush, and reliable
read-after-write.

## 5. Architecture

```text
AsyncSimpleStorageManager
          │ ZMQ
          ▼
SimpleStorageUnit
   ├── DRAM records
   ├── record index, LRU, and byte accounting
   ├── NAS data files
   ├── NAS index
   └── background NAS writer
```

Each StorageUnit creates a namespace such as:

```text
{storage_path}/{run_namespace}/storage-unit-{rank}/
```

The namespace is unique to the current run. Multiple StorageUnits can share
the NAS root without sharing indexes or files.

### DRAM record state

Each resident record stores its value, logical byte size, access timestamp,
and a monotonically increasing version number. The unit maintains
`resident_logical_bytes` as the sum of the configured accounting sizes.

The accounting size is the canonical serialized payload size plus a fixed
record-metadata allowance. It is a deterministic logical budget, not a
promise about process RSS: Python allocator behavior, tensor allocator
overhead, and ZMQ buffers are tracked only by the existing RSS metrics.
The same logical size is used for remote-capacity accounting; actual NAS
physical usage is reported separately.

If a value cannot be encoded by the existing supported serialization path,
the put is rejected before that record becomes visible.

### NAS data and index

NAS data is written in field-oriented batches to appendable data files. The
in-memory NAS index maps each record to its current file location, length,
version, and checksum. A new version is appended for an update; an older
physical record may remain until remote file reorganization.

Data is published only after the payload write succeeds. A failed or
unfinished write is not present in the index and cannot be returned by get.

Remote file reorganization removes stale versions and deleted records. It is
allowed to run asynchronously; stale physical bytes are never logically
visible. If physical NAS capacity is exhausted before reorganization can
free space, new writes are subject to the same backpressure rules as other
NAS failures.

### Background writer

The existing ZMQ worker remains the serialized request path. A per-StorageUnit
background writer consumes a bounded queue and performs NAS I/O. Shared state
is protected by a lock and version checks. At most one active write task is
kept for a given record; duplicate tasks are merged or cancelled.

## 6. Core data flows

### 6.1 Put

The StorageUnit classifies every `(global_index, field)` in the request.

- A new record is written to DRAM.
- A DRAM record is overwritten in DRAM and receives a new version.
- A NAS record is updated by appending a new NAS value and publishing its new
  index entry; it is not promoted to DRAM.
- If all records in a batch have the same state, a batch fast path is used.
- If states are mixed, the request is split into DRAM and NAS sub-batches and
  the results are merged.

The storage manager reports success to the controller only after all target
StorageUnits complete their put operations. Each record is atomic; a
cross-record or cross-StorageUnit transaction is not promised.

### 6.2 Get

The request is split into DRAM records and NAS records. DRAM values are read
directly. NAS values are fetched in batches, decoded through a temporary DRAM
buffer, and discarded after the response is assembled. Results are merged in
the original `global_indexes` and field order. A NAS hit does not change tier
placement in the first version.

Successful reads refresh the access timestamp of the requested records.

### 6.3 Asynchronous offload

When `resident_logical_bytes` exceeds the high watermark, the writer selects
eligible DRAM records by oldest access time. Records involved in a put, get,
clear, or another write task are excluded.

Candidates are grouped by field and written to NAS in batches. After all
payloads for a record are written, the index is updated. The writer then
checks that the record version is unchanged. Only an unchanged version may
be removed from DRAM and subtracted from `resident_logical_bytes`.

The target for one cycle is to release at least

```text
max(current_usage - high_watermark * capacity,
    eviction_ratio * capacity)
```

bytes, subject to available eligible records.

### 6.4 Clear

Clear invalidates DRAM records and NAS index entries for all fields of the
requested samples. It also invalidates the versions of pending writes, so an
old asynchronous result cannot resurrect a deleted record. Physical file
cleanup can be retried asynchronously after logical invalidation.

Clear remains idempotent for missing records. The controller may release a
global index only after logical invalidation succeeds on every target
StorageUnit.

## 7. Concurrency and failure semantics

### Version ordering

Every background write carries the version observed when it was queued. A
newer put or clear makes an older result stale. Stale results may be cleaned
from NAS, but may not replace the current index entry or delete a newer DRAM
value.

### Put and NAS failures

- A failed new/DRAM write leaves the previous state unchanged.
- A failed NAS update leaves the previous NAS version readable and causes the
  put to fail.
- A batch can have partial physical progress, but only successful records are
  published; the controller is not notified unless all target StorageUnits
  report success. A successfully published record remains valid and can be
  safely overwritten by a retry.

### Get failures

NAS I/O errors, missing indexed files, checksum failures, and size mismatches
are returned as storage errors. They are not converted to `None` or empty
values.

### Queue, capacity, and backpressure

Offload failure does not force-evict the only copy. Queue saturation may let
logical DRAM usage temporarily exceed the high watermark, but not the hard
`memory_capacity_bytes` limit. At the hard limit, put waits for a bounded
period and then returns a capacity/backpressure error.

### Clear and index reuse

The current manager behavior that only logs shard-clear exceptions is not
sufficient for the remote tier. Logical clear failure must propagate so the
controller cannot release an index that might still be visible. Physical
file deletion failure is retried separately after the record has been made
logically inaccessible.

### Lifecycle

On normal close, the system stops accepting requests, stops the writer,
waits for or cancels in-flight tasks, and removes the current run namespace
before destroying the Ray actor. Initialization never scans old namespaces.
An orphaned namespace after a crash is outside the recovery contract and may
be handled by a later cleanup tool.

## 8. Complete checkpoint semantics

Checkpoint includes all logical records regardless of tier.

1. A StorageUnit establishes a snapshot barrier, pauses put/clear and new
   offload scheduling, and waits for current NAS writes.
2. DRAM records are read directly; NAS records are read in batches.
3. The complete logical dataset is streamed into an independent checkpoint
   format containing type information, lengths, versions, and checksums.
4. The checkpoint does not depend on the original NAS path, file offsets, or
   run namespace.
5. Loading builds a temporary restore state, restores records under the
   current DRAM budget, and writes excess records to the current NAS
   namespace. The temporary state replaces the current state only after all
   records and remote writes succeed.
6. Load returns success only after all remote writes complete. Any read,
   serialization, or write failure fails the checkpoint operation, cleans
   temporary output, and leaves the pre-load state intact.

## 9. Observability

Existing SimpleStorage metrics remain available. The remote tier adds:

- resident logical bytes;
- current remote logical bytes;
- best-effort remote physical bytes;
- pending and in-flight offload records;
- offload success, failure, and retry counts;
- remote read count and bytes;
- backpressure count and wait time;
- current DRAM and NAS record counts.

Logs include the StorageUnit, batch size, byte counts, retry count, and failure
reason, but never payload contents.

## 10. Verification and acceptance tests

### Remote file behavior

- Batch field write/read;
- update version ordering;
- atomic publish using temporary files and rename;
- stale-version suppression;
- idempotent clear and deletion invalidation;
- injected I/O failure, checksum failure, and disk-full behavior;
- StorageUnit namespace isolation.

### Tier behavior

- High-watermark trigger and logical byte accounting;
- record-level LRU selection;
- new/DRAM/NAS update paths;
- same-tier fast path and mixed-tier fallback;
- no promotion after NAS get;
- races among offload, put, get, and clear;
- bounded queue, retry, and hard-limit backpressure.

### Manager and controller behavior

- Mixed DRAM/NAS get preserves ordering and types;
- batch field update does not perform per-sample read-modify-write;
- controller is notified only after successful puts;
- clear followed by immediate global-index reuse cannot expose old NAS data;
- clear failure prevents premature index release.

### End-to-end behavior

- All existing tests pass with offload disabled;
- offload under a very small DRAM budget remains readable;
- complex tensor, nested tensor, NumPy, and non-tensor values round-trip;
- NAS failure and recovery produce backpressure, not data loss;
- mixed-tier complete checkpoint can be restored under a different NAS path;
- multiple StorageUnits share one NAS root without namespace collisions.

Tests use temporary POSIX directories and deterministic clocks/events rather
than fixed sleeps. A separately gated integration test may use a real shared
NAS mount to validate deployment assumptions.

Performance measurements cover field-major batch read/write amplification,
offload queue throughput, NAS tail latency, and logical-byte versus RSS
behavior. Performance parity with Mooncake is not an acceptance requirement;
data correctness and default-mode compatibility are.

## 11. Comparison with Mooncake behavior

The comparison target is TransferQueue's intended Mooncake
`offload-on-evict` behavior, not Mooncake's internal master implementation.

Comparable behavior:

- field-level logical keys and transparent `put/get/clear` APIs;
- asynchronous spill under memory pressure;
- no data loss when offload cannot proceed in non-force mode;
- remote get without automatic promotion in the first version;
- batch results preserve requested order and types;
- no TransferQueue-level restart recovery guarantee.

Intentional implementation differences:

- Mooncake uses a remote offload client and its transport protocol; SimpleStorage
  uses a shared POSIX NAS mount;
- Mooncake's control plane owns replica and capacity management; SimpleStorage
  owns logical byte accounting and its writer queue;
- Mooncake's native client handles placement of an existing remote KV; the
  SimpleStorage tier-aware path directly updates a NAS record;
- SimpleStorage retains its existing sample-count capacity limit.

Mooncake master eviction policy, replica reference counts, leases, heartbeats,
and Transfer Engine details are internal and are not part of the SimpleStorage
behavioral contract.

## 12. Future extensions

- promotion-on-hit with an admission policy;
- restart recovery and durable NAS metadata;
- a more advanced remote file organization or compaction policy;
- configurable queue/retry/cleanup parameters;
- distributed remote storage rather than a shared NAS mount.
