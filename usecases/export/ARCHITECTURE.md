# Export Feature Architecture

## Overview

The export feature produces point-in-time snapshots of Weaviate collections as
Parquet files on an external storage backend (S3, GCS, Azure). It uses a
**2PC-like protocol** (Prepare/Commit, but without the atomicity guarantees
of a true two-phase commit) across the cluster so that every
participating node anchors its snapshot in the same coordinated window, then
scans and uploads independently.

```
                        +-----------+
                        |  Client   |
                        +-----+-----+
                              |
                     POST /v1/export/{backend}
                              |
                        +-----v-----+
                        | Scheduler |  (coordinator node)
                        +-----+-----+
                              |
                 Phase 1: Prepare (all nodes)
                              |
                 Phase 2: Commit  (all nodes)
                              |
              +---------------+---------------+
              |                               |
    +---------+---------+           +---------+---------+
    | Participant       |           | Participant       |
    | node-1            |           | node-2            |
    |                   |           |                   |
    | Prepare:          |           | Prepare:          |
    |   snapshot shards |           |   snapshot shards |
    | Commit:           |           | Commit:           |
    |   scan -> parquet |           |   scan -> parquet |
    |   upload          |           |   upload          |
    +-------------------+           +-------------------+
```

## 2PC-like Coordination Protocol

The protocol borrows the Prepare/Commit shape of two-phase commit but
intentionally does not provide true 2PC atomicity. The goal of the two
phases is narrower: strongly guarantee that only one export runs at a time
across the cluster (each node reserves a single-export slot during Prepare
via CAS, and Commit only proceeds once all nodes have confirmed their
reservation). Exports are idempotent and produce no side effects on
failure, so best-effort abort is sufficient: if a node fails after Commit,
the remaining nodes cancel and the user re-runs the export.

The coordinator (Scheduler, on the node that receives the HTTP request) drives
the protocol. All persistent state lives on the backend (metadata JSON,
per-node status files, Parquet files). The coordinator is stateless after the
initial response.

**Phase 1 -- Prepare.** The coordinator validates the request, resolves
classes, and determines shard ownership (one replica per shard, least-loaded
strategy). It then sends Prepare to all nodes concurrently. Each participant
checks the export ID, bucket and path again in `validateRequest`, against its own
configuration. All nodes therefore need the same `EXPORT_ENABLED`,
`EXPORT_DEFAULT_BUCKET` and `EXPORT_DEFAULT_PATH`. The caller's permissions are
not checked again, because the request names no user.

The participant then reserves an export slot (one active export at a time via
CAS) and arms a 2 min auto-abort timer. Holding the slot, it checks that the
backend has neither `export_metadata.json` nor this node's own status file for
this ID. The status file matters when each node exports to its own disk, where
only the coordinator has the metadata file. Only then does the participant
restart the timer and start snapshotting all assigned shards in a background
goroutine. Prepare does not wait for the snapshot, which may still be in flight
when it returns.

**Phase 2 -- Commit.** Sent to all nodes concurrently. Each participant waits
for its snapshot goroutine (`<-pending.done`), initializes the backend (e.g.
S3 client verification), then launches the scan+upload in a background
goroutine. The `Export()` HTTP response is sent only after all nodes have been
committed; scanning continues in background goroutines.

**Abort.** Any failure during Prepare or Commit triggers `abortAll()`: a
best-effort sweep using a fresh 15 s context. User-initiated cancel
(`DELETE /v1/export/{id}`) writes `CANCELED` metadata first and then runs the
same sweep. Canceling a canceled export again answers 409, but repeats the sweep
for nodes that the first cancel did not reach. The 2 min auto-abort timer prevents
leaked reservations if the coordinator crashes between phases.

**Attempt ID.** The coordinator generates an ID for each create and sends it
with Prepare, Commit and Abort. A participant ignores an abort and refuses a
commit from another attempt than the one holding its slot. A create that is
refused because its export ID is already active therefore cannot abort the
running export. A user's cancel sends the attempt ID stored in
`export_metadata.json`. Metadata written by an older release has none. A first
cancel then stops any attempt with that export ID, and a repeated one stops
nothing, since it could hit another export.

## Snapshots

Snapshots use hard-linked LSM segment files so the long-running scan never
holds locks and concurrent writes continue unblocked. WAL files are the
exception: they are **copied** (not hard-linked) because they are mutable —
if the shard loads after the snapshot is taken, the original WAL could be
modified, which would corrupt a hard-linked snapshot. The copy is atomic
(temporary file + rename) so a crash never leaves a partial WAL. See the
godoc in `adapters/repos/db/lsmkv/bucket_snapshot.go` for the full mechanism
(flush cycle pausing, hard-link safety, snapshot lifecycle, and cleanup).

Unloaded shards (cold tenants) are snapshotted directly from disk: immutable
files (segments, bloom filters, count-net-additions) are hard-linked, and WAL
files are copied. Offloaded/frozen tenants are skipped with a `SkipReason`.

## Parallel Scan and Parquet Writing

Each shard snapshot is split into key ranges scanned by a worker pool
(`EXPORT_PARALLELISM` workers, GOMAXPROCS by default, capped at
`GOMAXPROCS * 4`), producing one or more Parquet files per range.

**Range computation:** `computeRanges` uses `QuantileKeys` to split the key
space. Range count is bounded between `count / maxObjectsPerRange` and
`count / minObjectsPerRange` (50K--500K objects).

**Per-file pipeline:** Each file a `scanJob` writes gets a 16 MiB buffered pipe
connecting a `ParquetWriter` to a backend upload goroutine. Once a file reaches
1 GiB, the scan waits for its upload and writes the next row to a new file.
parquet-go keeps a file's page index and footer metadata in memory until the
file closes, and both grow with the file. The writer flushes its row buffer at
256 rows or 4 MiB and ends a row group at 32 MiB. parquet-go holds the open row
group in memory, so its bytes reach the pipe only when the row group ends. The
writer starts a new page in a column at about 8 MiB before Zstd compression, so
a very large row makes a larger page. The scan seeks to its start key with a
bucket cursor, deserializes each object via `storobj.ExportFieldsFromBinary`,
and writes a `ParquetRow`.
Cleanup goroutines shut down snapshot buckets and remove directories after all
ranges of a shard complete.

**File naming:** `{className}_{shardName}_{fileIndex:04d}.parquet`. A shard
numbers its files from 0000 in the order its ranges open them, so a file number
does not identify a key range. Collection and tenant names are stored as
file-level Parquet metadata, not as row columns.

## Status and Monitoring

### Files on the Backend

```
{homeDir}/
  export_metadata.json                              # source of truth
  node_{nodeName}_status.json                       # per node, before any Parquet file, then every 10 s
  {className}_{shardName}_{fileIndex:04d}.parquet
```

### States

Export-level: `STARTED` → `TRANSFERRING` (live only, never persisted) →
`SUCCESS` / `FAILED` / `CANCELED`.
Shard-level: `TRANSFERRING`, `SUCCESS`, `FAILED`, `SKIPPED`.

### Progress Reporting

Lock-free: `ParquetWriter.Flush` → `onFlush` callback →
`ShardProgress.objectsWritten.Add` (atomic). The status writer goroutine
(every 10 s) calls `SyncAndSnapshot()` to copy atomics into the JSON-visible
field and writes the result to the backend.

### Status Assembly and Metadata Promotion

`Scheduler.Status()` and `Participant.tryPromoteMetadata()` both read per-node
status files and store the export's outcome in the metadata. Only `Status()`
checks liveness, so it can store `FAILED` for a node that then succeeds. The later
write wins.

Both write through `writeExportOutcome`, and so does `Export()` when a commit
fails. It reads the metadata again and keeps a stored `CANCELED`. A cancel stores
`CANCELED` before it stops any node, so the failures it causes never replace it.
It stores `CANCELED` again afterwards, because an outcome checked just before the
first write can have replaced it. An outcome whose write lands even later still
replaces it.

## Concurrency

| Primitive | Purpose |
|-----------|---------|
| `mu` (Mutex) | Guards prepared state, abort timer, cancel func, pending snapshot, active slot |
| `activeExport`, `activeAttempt` | One-export-at-a-time slot (CAS in Prepare, cleared in `clearAndRelease`) |
| `pending.done` (channel) | Snapshot goroutine → Commit handoff |
| `exportWg` (WaitGroup) | Graceful shutdown waits for in-flight exports |
| `ShardProgress.objectsWritten` (atomic) | Lock-free progress counter between scan workers and status writer |

**Context hierarchy:**
`shutdownCtx` → `snapshotCtx` (per Prepare) and `shutdownCtx` → `exportCtx`
(per Commit, canceled on Abort or sibling failure).

**Sibling health:** Two background goroutines per export -- status flush
(every 10 s) and sibling check (every 60 s, reads status files with
`IsRunning` RPC fallback). On sibling failure: cancel local export, best-effort
abort to remaining siblings.

## Startup and Shutdown

Startup (`configure_api.go`): Create `Participant` → register cluster API
routes → create `Scheduler` → register REST handlers.

Shutdown: `Scheduler.StartShutdown` rejects new exports, then
`Participant.StartShutdown` cancels `shutdownCtx`, then `Participant.Shutdown`
waits on `exportWg`. In-flight exports detect cancellation on the next cursor
step and exit; metadata promotion still runs before the goroutine returns.

## File Map

| File | Role |
|------|------|
| `usecases/export/scheduler.go` | 2PC-like coordinator, metadata I/O, status assembly |
| `usecases/export/participant.go` | Per-node: slot, snapshot, scan orchestration, sibling monitoring |
| `usecases/export/parallel_scan.go` | Key ranges, scan jobs, range writer pipeline |
| `usecases/export/parquet_writer.go` | Batched Parquet writing with Zstd |
| `usecases/export/types.go` | Request/response types, `Selector` and `BackendProvider` interfaces |
| `usecases/export/transport.go` | `ExportClient` and `NodeResolver` interfaces |
| `entities/export/status.go` | Status and shard-status enums |
| `adapters/repos/db/export.go` | `DB.SnapshotShards`, shard ownership, snapshot dispatch |
| `adapters/repos/db/lsmkv/bucket_snapshot.go` | `CreateSnapshot`, `NewSnapshotBucket`, hard-link logic |

