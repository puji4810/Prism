# Coroutine and Async API Design

This document describes Prism's structured concurrency runtime, coroutine integration, and execution model. Prism uses a lane-isolated executor architecture where synchronous DB work, blocking file I/O, CPU continuations, ordered file writes, and background maintenance use distinct execution resources.

## 1. Architectural Layers

```
Layer 1: TaskScope — structured concurrency, stop propagation, join, quarantine
Layer 2: AsyncRuntime — executor dispatch
  |-- CPU Executor (CpuThreadPool — CPU tasks and coroutine resumes)
  |-- DB Write Executor (SerialExecutor — WriteCoordinator drain)
  |-- Blocking I/O Executor (BlockingExecutor — file factories, metadata, fallback I/O and read callbacks)
  |-- Compaction Executor (BlockingExecutor — merges and shared flushes)
  |-- Optional Flush Executor (BlockingExecutor — one worker per runtime)
  |-- Serial Executor (SerialExecutor — FIFO ordered writable files)
Layer 3: AsyncOp — awaitable bridge, suspend/resume handshake
Layer 4: AsyncEnv / AsyncDB — public async API surface
```

### 1.1 Overall Four-Layer Architecture

```mermaid
graph TD
    subgraph L4["Layer 4 — Public API"]
        ADB[AsyncDB]
        AEnv[AsyncEnv]
        AF[AsyncFile]
    end
    subgraph L3["Layer 3 — Awaitable Bridge"]
        AOp["AsyncOp<T>"]
        GOp["AsyncGetOp"]
        AWOp["AsyncWriteOp"]
    end
    subgraph L2["Layer 2 — Async Runtime"]
        CPU["cpu_executor"]
        DBW["db_write_executor"]
        READ["blocking_io_executor"]
        COMP["compaction_executor"]
        FL["flush_executor (optional)"]
        SER["serial_file_executor"]
    end
    subgraph L1["Layer 1 — Structured Concurrency"]
        SCOPE["TaskScope"]
        STOP["StopSource / StopToken"]
        Q["Quarantine"]
    end

    ADB --> AOp
    ADB --> AWOp
    AEnv --> AOp
    AF --> AOp
    ADB --> GOp
    GOp -->|Cold open and read callbacks| READ
    GOp -->|Default coroutine resume| CPU
    AOp --> READ
    DBW -->|Background work| COMP
    DBW -->|Parallel flush| FL
    AOp --> SER
    AWOp --> DBW
    SCOPE --> STOP
    STOP --> AOp
    STOP --> Q
```

### 1.2 Choosing a continuation executor

Prism chooses where to continue at `co_await`. The operation still executes on the lane assigned to its work.

```cpp
auto result = co_await db.GetAsync({}, key).ResumeOn(client_pool);
auto status = co_await db.PutAsync({}, key, value);
```

1. An explicit `ResumeOn(executor)` takes precedence, including for cache hits, errors and already completed operations. It applies to one await. A named operation can be bound with `std::move(op).ResumeOn(executor)`.
2. Otherwise Prism captures the current `CpuThreadPool`, including a caller pool outside the DB runtime. The second await above inherits `client_pool` if it is a Prism CPU pool.
3. When no CPU pool is active, runtime operations default to the runtime CPU pool. A read that completes during submission on an ordinary caller thread can continue there. Dedicated runtime workers always hand user code off by default.

A single remote completion prefers the captured CPU worker, or a round-robin worker when no context was captured. If that worker appears busy, the scheduler checks one adjacent worker for a sleeper. A burst of suspended writers keeps the captured worker for each available context to limit migration. Sleep flags are hints. The queue mutex protects sleep registration and notification. Work stealing can move the continuation to another worker in the same pool. A custom executor only needs `Submit(InlineJob)`. Prism always submits to an explicitly bound custom executor and relies on its execution policy. Custom executors must accept work exactly once without throwing. They are not automatically inherited by the next await. All selected executors are borrowed and must outlive the operation. Standalone `AsyncOp` with no caller pool, binding or runtime default retains direct delivery.

### Cooperative budget

A CPU worker samples its local queue after taking a job. With zero or one job still waiting it starts with 64 inline continuations. At queue depths 2, 4 and 8 the budget drops to 16, 8 and 4 respectively. Immediate completion and inline resume both consume one unit. Nested awaits share the budget. At exhaustion the worker checks its local queue again. An empty queue renews the 64-unit budget. With waiting work, the continuation goes to the local queue tail. These two checks keep queue sampling off the per-read fast path.

Recursive CPU resumes also have a depth limit of 64 so renewal cannot grow the call stack indefinitely. The budget only acts at Prism await points. It cannot interrupt arbitrary computation between awaits or enforce a wall-clock deadline.

### Waiting for a TaskScope

Inside a coroutine, submit the independent children first and await their
shared completion once. Keep any referenced data alive until the children
finish. In this example the result variables are constructed before the
scope so they also outlive its destructor during unwinding.

```cpp
int left = 0, right = 0;
TaskScope scope(cpu);
scope.Submit([&] { left = compute_left(); });
scope.Submit([&] { right = compute_right(); });
co_await scope.JoinAsync();
if (scope.QuarantineSink().Size() == 0)
    consume(left, right);
```

- A ready wait continues on the caller subject to its CPU worker's inline
  budget. With queued work and an exhausted budget, the parent yields.
- A suspended wait returns to the caller's CPU pool via `SubmitContinuation`.
  Without a caller pool, a concrete runtime lane supplies its default CPU
  pool. Otherwise the scope executor handles resumption according to its
  submission policy. A type-erased `ExecutorRef` carries only that policy.
- Multiple waiters may observe the same completion. Finish submitting the
  batch before joining. A child must never join the scope that counts it.
  Requesting stop still waits for the children to finish. Inspect the
  quarantine or operation state for cancelled work and errors.
- Keep the selected executors available for nonthrowing, exactly-once
  continuation submission through resumption. Destroying a suspended awaiter
  invalidates pending callbacks. The frame owner must still serialize
  destruction with a callback that has begun resuming the frame. Destruction
  of a scope in an abandoned frame performs a synchronous join.
- A synchronous `Join()` on the scope's CPU pool may execute its queued
  children on the calling worker. Release any locks they need first.
  Use `JoinAsync()` to suspend the parent and return to normal scheduling.

### 1.3 Executor Routing: Who Runs What

```mermaid
graph LR
    subgraph Work["Incoming Work"]
        COMPACTION["Level merge"]
        FLUSH["Immutable flush"]
        IO["File I/O<br/>(AsyncEnv)"]
        DBOPEN["DB Open<br/>(AsyncDB)"]
        DBGET["DB Get<br/>(AsyncDB)"]
        DBWRITE["DB Put/Delete/Write<br/>(AsyncDB)"]
        WRITE["Ordered File Write<br/>(AsyncWritableFile)"]
    end

    subgraph Execs["Executors"]
        READ["blocking_io_executor (4 thr)"]
        DBWR["db_write_executor (1 thr)"]
        COMP["compaction_executor (1 thr)"]
        FL["flush_executor (1 thr if enabled)"]
        CPU["cpu_executor (N thr)"]
        SER["serial_file_executor (1 thr)"]
    end

    COMPACTION --> COMP
    FLUSH -->|Default| COMP
    FLUSH -->|Parallel| FL
    IO --> READ
    DBOPEN --> READ
    DBGET -->|Cold open and read callbacks| READ
    DBGET -->|Default coroutine resume| CPU
    DBWRITE --> DBWR
    WRITE --> SER

    DBWR -->|"Default continuation"| CPU
    READ -->|"Default continuation"| CPU
    SER -->|"Default continuation"| CPU
```

- **cpu_executor**: CPU tasks, affinity APIs and coroutine resumes
- **db_write_executor**: per-DB `WriteCoordinator` drain for `PutAsync`, `DeleteAsync`, `WriteAsync`, and sync `Database::Write`
- **blocking_io_executor**: `AsyncEnv` blocking file I/O, filesystem metadata, cold table opens and read callbacks
- The compaction worker runs level merges and, by default, immutable flushes. An optional flush worker lets the two build SSTs concurrently.
- **serial_file_executor**: FIFO-ordered `AsyncWritableFile` Append/Flush/Sync/Close

### 1.4 Compaction: Structured Lifetime & Cancellation

```mermaid
stateDiagram-v2
    [*] --> Idle: DB open
    Idle --> Queued: ScheduleIfNeeded
    Queued --> Building: Start work
    Queued --> Idle: Stop before start
    Building --> Ready: Outputs verified
    Building --> Discard: Stop or build failure
    Ready --> Discard: Stop, background error or stale inputs
    Ready --> Installing: Acquire DB install slot
    Installing --> Published: MANIFEST success
    Installing --> Retained: MANIFEST failure
    Published --> Idle: Release files and guard
    Retained --> Idle: Keep files until reopen and reject writes
    Discard --> Idle: Remove outputs and release guard
```

The diagram follows one job. A builder that finds the DB install slot occupied transfers its operation guard to the ready job and returns. The current installer drains ready jobs under the same shutdown protocol. A stop request during MANIFEST I/O allows that commit to finish and suppresses new work.

## 2. Async Runtime and Execution Model

The `AsyncRuntime` is the central runtime container. Callers construct it explicitly from a `CpuThreadPool&`; async handles keep non-owning runtime pointers, so the runtime must outlive those handles and operations.


| Executor            | Type                       | Threads         | Schedules                                                                    |
| ------------------- | -------------------------- | --------------- | ---------------------------------------------------------------------------- |
| `cpu_executor`      | `CpuThreadPool`            | N (caller-owned) | CPU continuations, timers, affinity, reactor read resumes                    |
| `db_write_executor` | `SerialExecutor`           | 1               | Per-DB `WriteCoordinator` drain and grouped WAL commit control               |
| `blocking_io_executor`     | `BlockingExecutor`         | 4               | `AsyncEnv` file I/O — blocking reads and filesystem metadata                 |
| `compaction_executor` | `BlockingExecutor`       | 1               | Level merges and shared flushes                                              |
| `flush_executor` | `BlockingExecutor` | 0 or 1 | Immutable flushes when parallel construction is enabled |
| `serial_file_executor`       | `SerialExecutor`               | 1               | FIFO-ordered `AsyncWritableFile` Append/Flush/Sync/Close                     |

The default runtime owns seven lane threads. To share one extra flush worker across all DBs opened on the runtime, set the option at construction.

```cpp
prism::AsyncRuntime runtime(pool, { .enable_parallel_flush = true });
auto database = co_await prism::AsyncDB::OpenAsync(runtime, options, path);
```

`max_lane_threads` excludes the CPU pool and reactor. Zero leaves the count uncapped. A cap of five permits parallel flush and one blocking I/O worker. A lower positive cap selects the shared worker and the existing four-thread minimum. Check `runtime.FlushExecutor() != nullptr` for the effective setting.

### Point reads

`GetAsync` pins the database when the operation is created. At `co_await`,
the caller or a CPU worker probes inline. Calls on a runtime-owned worker
transfer to the CPU pool first so a sequence of hot reads cannot monopolize
the write, file, blocking I/O, compaction or flush worker. The awaiting coroutine
must remain alive through completion. The awaiter stores its result and
suspend/resume handshake in the frame.

Both read drivers use the same stages.

1. `PointRead::Probe` acquires a read view and resolves the snapshot once.
   A value, tombstone, invalid snapshot or absence of candidate tables ends
   the lookup. Only a remaining SST candidate needs table search state.
2. `TableCursor` scans overlapping L0 files in version order and selects at
   most one candidate per higher level. The async search retains the view,
   encoded internal key and cursor across I/O.
3. `Table::ProbeBlock` checks the index, filter and block cache. Only a
   missing block needs a sync or async block read. Both paths seek newly
   loaded data through `SeekLoadedBlock`.

A blocking I/O worker opens a cold table and continues the search with the
pinned cache handle. Cache hits and mapped views can complete inline. After
an asynchronous block read, a blocking I/O worker decodes the block and
continues the search. The search releases cache handles and the read guard
before completing the operation. The awaiting coroutine follows the
continuation rules in section 1.2.

### Writes

Awaiting an `AsyncWriteOp` from `PutAsync`, `DeleteAsync` or `WriteAsync` submits a request to the same per-DB coordinator as a synchronous write. The coordinator drains on `db_write_executor`, groups contiguous requests with the same sync policy, writes one merged WAL record and publishes visibility in order.

The FIFO accepts up to `Options::max_queued_writes` requests (default 1024) and `Options::max_queued_write_bytes` encoded batch bytes (default 8 MiB). A request that would exceed either limit completes with `Busy` before sequence reservation or WAL submission. The caller can reduce concurrency or retry with backoff. A retry joins the tail as a new request. Shutdown takes precedence over queue limits.

An idle coordinator admits a single request even if its indivisible batch exceeds the byte limit. Setting either limit to zero permits only this idle admission. Requests count against both limits until selected. The coordinator holds at most one selected group, including a parked group, outside the FIFO. Each group takes up to 128 requests and 1 MiB of encoded data, with a larger first batch processed alone. These limits cover queued data only. Caller-owned operations, the selected group, WAL buffers and retained read views use additional memory.

The DB write executor polls briefly after finishing a job when both its queue and timer list are empty and the runtime CPU pool reports at least one idle worker. This hint only controls the decision to poll. It never suppresses a required wakeup. The default `AsyncRuntimeOptions::write_spin_budget` is 5 µs. Use `std::chrono::microseconds{0}` to park immediately when conserving CPU is more important. Each submission interrupts the poll, and the worker checks the queue under its mutex before sleeping. The ordered file executor parks immediately. CPU and blocking queues claim a sleeping worker's token under the queue mutex and release the semaphore after unlocking on enqueue.

Before reserving sequence numbers, the selected group holds its place and the coordinator's operation guard across each retry.

- L0 slowdown schedules one 1 ms retry per group on the serial executor's timer queue. Other DBs can run on the same executor during this interval.
- Only this L0 timer may extend the unreserved group, once, before retrying admission. With at least 16 requests across the selected group and FIFO, the coordinator takes a contiguous prefix of compatible requests. It stops at a different sync flag, 128 requests or 4 KiB of encoded batches including the original group. Larger original groups keep their members. The ordinary selection limit remains 1 MiB with one indivisible first request allowed. Pacing, rotation and event retries never refill a group. The queue mutex is released before entering the DB planner.
- Runtime counters `write_refill_count`, `write_refill_requests` and `write_refill_bytes` count successful extensions, additional requests and additional encoded bytes at selection time. Admission can still fail after the refill.
- One mutable memtable can accept writes while the previous immutable table flushes. The size check occurs between groups, so a whole group can push the mutable table over `write_buffer_size`. The next rotation waits if the immutable slot is still occupied. L0 stop applies even when the mutable table has space.
- With `Options::enable_write_pacing` (default `true`), a group that could write immediately may take a single 50–250 µs timer while the immutable table flushes. L0 slowdown takes priority. The timer holds the drain guard, releases the executor and rechecks write admission on expiry. A completed flush affects subsequent decisions immediately. A previously scheduled timer still runs to expiry.
- A blocked rotation or L0 stop registers one pending retry under the DB mutex. Flush, compaction completion, background error and shutdown consume the registration under that same mutex and enqueue a recheck. A wake alone never grants permission to write.
- WAL rotation runs on a blocking I/O worker. Under the DB mutex it takes ownership of the active log and either adopts a prepared log or reserves a fresh number. It releases the mutex to open a replacement if needed and close the previous log. The in-flight group excludes other writers and its drain guard keeps finalization from closing either file. After reacquiring the mutex it rechecks shutdown, background errors and pressure before publishing the memtable and reserving sequences. WAL submission and publication of write results stay on the serial executor.

Each DB measures time per immutable arena byte from rotation to successful MANIFEST installation, including flush queue time. The first completed flush initializes the estimate. Each later sample gets 25% weight, capped at twice the previous estimate before weighting. Current table bytes times this estimate give the expected flush duration `T`. For mutable occupancy `f`, excluding the initial empty arena, the target elapsed time is `T × f²`. The first quarter of the buffer is free of pacing. If the observed average group accounts for less than 25 µs of predicted flush time, the timer overhead would dominate and the group skips pacing.

The requested delay is the target minus time since rotation, including prior WAL work and waits. Differences under 50 µs are ignored and each request is capped at 250 µs. Scheduling can extend the actual wait. The runtime records `write_pacing_count` and `write_pacing_total_us` separately from L0 slowdown and waits for the immutable slot. Disabling pacing preserves all queue, rotation and L0 limits.

Once a group that rotated the WAL commits, the coordinator reserves a new log number and submits one speculative open to the blocking I/O pool. This ordering keeps the triggering append ahead of preparation even when the pool has one thread. A subsequent rotation arriving during preparation registers an event retry. A speculative open failure lets that rotation perform an ordinary open. Each DB holds at most one extra empty WAL. Shutdown waits for pending creation, closes the spare and attempts to remove it. An empty WAL left by a crash or failed cleanup is valid during recovery. The first rotation still opens its own file.

A failed open restores the previous log. A failed close stops further writes and leaves the old memtable available to readers. Recovery and file cleanup use the MANIFEST log number and previous log number, so closing the retired log never authorizes its deletion. The immutable flush moves the recovery boundary when it installs the SST. MANIFEST I/O may overlap a new reservation and must preserve the current in-memory file and sequence counters.

Each DB has one flush slot and one merge slot. The shared worker can service a flush at a merge checkpoint. With a separate flush worker, rotation schedules the flush directly and the merge skips those checks. Each slot protects all output file numbers through SST verification and MANIFEST installation. The installer serializes flushes, merges and metadata-only moves across the interval when MANIFEST I/O releases the DB mutex. A ready builder can return while another installer drains both slots. A failed MANIFEST write may have reached disk, so the DB retains the affected files until reopen and rejects subsequent writes. See [the publication protocol](adr/0003-parallel-flush-build-serialized-install.md).

When the installer takes a standalone flush, it chooses a level under the DB mutex using the current version. It can advance as far as L2 if no intervening or destination file overlaps the user-key range. Each step also limits overlap with the following level to ten times `max_file_size`. A flush with an outstanding merge stays in L0. A nested flush defers file cleanup to the outer merge. A parallel flush can reclaim retired WALs while the merge continues. Overlapping cleanup requests trigger another scan by the active cleaner. WAL replay still creates L0 files.

The picker expands L0 inputs until no additional file overlaps the enlarged range. Point reads search L0 first, so leaving an older overlapping file behind could hide newer data moved into L1. Combined file bounds use the internal comparator, including user-defined ordering and descending sequence numbers.

Shutdown rejects a parked group on its next check. An outstanding slowdown or pacing timer retains the drain guard until it fires. The wait metrics include the time to resume. `write_make_room_total_us` now covers the checks and rotation, with deferred waits recorded separately.

`AsyncEnv` file I/O operations use `blocking_io_executor` (4 threads), and ordered writable-file operations use `serial_file_executor` (1 thread).

## 3. Core Abstraction: `AsyncOp<T>`

The `AsyncOp<T>` class is the heart of Prism's async design. It is a C++20 awaitable that bridges synchronous work with asynchronous execution.

### Task-Agnostic Design

Unlike many async frameworks, Prism does not force a specific `Task` type on the user. Instead, Prism functions return `AsyncOp<T>`, which can be `co_await`ed in any coroutine that supports the standard C++20 coroutine protocol. This approach has two major benefits:

1. **Zero-Frame Overhead**: `AsyncOp` is not a coroutine function itself (it contains no `co_await` or `co_return`), so it does not create a coroutine frame when called. A frame is only created if the user decides to `co_await` it.
2. **Flexibility**: Users can integrate Prism into their existing coroutine systems (e.g., `asio::awaitable`, `boost::cobalt`, or custom task types).

### The Suspend/Resume Handshake

The awaiter owns a `Continuation` shared by the submission and completion paths. This handshake also covers DB reads, grouped writes, close, file reads and block reads.

- If publication wins the race, `TrySuspend()` observes the completed result and either continues inline or posts to the selected executor.
- If suspension wins, the completing side dispatches the continuation exactly once. Grouped writes can separate publication from dispatch to release DB resources first.

The submitting side must not access the frame after publishing suspension. The completing side must not access it after dispatch. A submitted continuation can run immediately on another worker.

## 4. Async Environment and Files (`AsyncEnv`)

`AsyncEnv` provides async wrappers for filesystem operations. Since coroutines often involve complex lifetime requirements, the async file APIs differ slightly from their synchronous counterparts.

### Buffer Lifetime Rules

In the synchronous `Env` API, `Read` often uses a `Slice*` and a `scratch` buffer. This is dangerous in coroutines because the `scratch` buffer (often on the stack) might be destroyed while the coroutine is suspended.

Prism provides two solutions in `AsyncRandomAccessFile`:

1. **`ReadAtAsync(uint64_t off, std::span<std::byte> dst)`**: A zero-copy API where the caller provides the buffer. The caller **must** ensure the buffer remains valid until the `co_await` completes.
2. **`ReadAtStringAsync(uint64_t off, size_t n)`**: A convenience API that returns an owning `std::string`. This is safer but involves a heap allocation and a copy.

### Read callbacks

Both forms of `ReadAtAsyncCallback` deliver results on the blocking I/O
executor, including errors and zero-length reads. The fallback worker calls
the callback directly after reading. The reactor pump passes completion to
an I/O worker so it can keep processing events. A CPU worker can therefore
receive a completion signal even when every CPU worker is occupied.

Keep the destination buffer alive through completion. The free function also
borrows the file. Keep callbacks short and avoid synchronous waits for work
on the same I/O executor. Awaiting `ReadAtAsync` or `ReadAtStringAsync`
still honors the selected continuation executor, including `ResumeOn`.

### FIFO Serialization in `AsyncWritableFile`

Database writes (appends to logs or SSTables) must be strictly ordered. `AsyncWritableFile` serializes operations through the `SerialExecutor` executor in `AsyncRuntime`, which provides FIFO-ordered execution on a single dedicated thread. This replaces the earlier ticket/CV scheme, eliminating per-operation worker thread blocking.

## 5. Async Database (`AsyncDB`)

`AsyncDB` is a high-level wrapper around the synchronous `Database` engine. It provides a move-only handle that internally manages shared state for safe async access.

### Lifecycle and Usage

- **Opening**: Use `AsyncDB::OpenAsync(runtime, options, dbname)` which returns an `AsyncOp<Result<AsyncDB>>`.
- **Snapshots**: Call `db.CaptureSnapshot()` to obtain a synchronous RAII `Snapshot` handle declared in `include/snapshot.h`. This handle is cheap to copy and can be passed into `ReadOptions` for async reads.
- **Operations**: `GetAsync`, `PutAsync`, `DeleteAsync`, and `WriteAsync` are the primary entry points.

### Operation lifetime and explicit close

Constructing a lazy operation pins the engine. A read enters the DB when it probes the current view, and a write enters the coordinator when awaited. Dropping an unstarted operation releases its pin. Dropping the public handle leaves previously created operations usable. Explicit close ends admission even for requests created earlier.

Use `db.Close()` on a synchronous handle or `co_await db.CloseAsync()` on an async handle. Concurrent closes share one result. A live iterator keeps the engine alive and causes close to return `Busy` without changing admission. Release the iterator and retry. Snapshots retain their registry independently. Capturing a snapshot after shutdown begins returns an empty snapshot.

| State at shutdown | Behavior |
| --- | --- |
| New request or lazy request awaiting admission | Returns `Shutdown` |
| Read holding a view, including a pending cold table open or block I/O | Keeps the view through the final lookup and returns the read result |
| Queued write or writer waiting for space | Returns `Shutdown` before sequence reservation |
| Reserved write group | Finishes WAL append, requested sync, apply and publication, or reports the actual failure |
| Flush or merge | Discards unpublished outputs at a safe checkpoint. A MANIFEST commit already in progress finishes before close. |

The finalizer waits for DB resource use to end. It closes the WAL and MANIFEST, releases caches and drops the database lock last. The first file close error is retained for subsequent close calls. Close relies on WAL recovery without forcing a memtable flush.

A completed close permits reopening the same path. User continuations may still be running. Keep the caller-owned runtime and suspended coroutine frames alive through completion of their operations. Shutdown does not cancel an individual coroutine or make it safe to destroy a suspended frame.

### Execution

- **Runtime dispatch**: `OpenAsync` routes to `blocking_io_executor`; `GetAsync` uses the point read protocol; write methods return `AsyncWriteOp` and enqueue into `WriteCoordinator`. `AsyncEnv` file factory, metadata, and blocking fallback operations route to `blocking_io_executor`. Order-sensitive writable-file operations route to `serial_file_executor`.
- **Structured writes**: The write path is no longer "run one synchronous write lambda on an executor"; it is queueing, grouping, WAL append/sync, and visibility publication under coordinator control.
- **Snapshot Safety**: Since SSTables are immutable and MemTables use sequence-number-based MVCC, a `Snapshot` obtained from the sync engine is safe to use across execution boundaries.

## 6. Migration Guide

Prism now documents only the final by-value handle model: `Database` for sync work, `AsyncDB` for coroutine work, and cheap-copy RAII `Snapshot` values routed through the `snapshot_handle` field on `ReadOptions`.

### Before

```cpp
// Older style: manual-lifetime sync handle plus a separately managed snapshot token.
auto legacy_handle = OpenLegacySyncHandle(options, name);
auto legacy_snapshot = AcquireLegacySnapshot(legacy_handle);

LegacyReadOptions read_options;
read_options.snapshot_handle = legacy_snapshot;
auto value = LegacyRead(legacy_handle, read_options, "k");
ReleaseLegacySnapshot(legacy_handle, legacy_snapshot);
```

### After (sync)

```cpp
auto db_result = prism::Database::Open(options, name);
if (!db_result.has_value()) {
    co_return db_result.error();
}

auto db = std::move(db_result.value());
prism::Snapshot snapshot = db.CaptureSnapshot();

prism::ReadOptions read_options;
read_options.snapshot_handle = snapshot;
auto value = db.Get(read_options, "k");
```

### After (async)

```cpp
prism::CpuThreadPool cpu_pool(8);
prism::AsyncRuntime runtime(cpu_pool);

auto db_result = co_await prism::AsyncDB::OpenAsync(runtime, options, name);
if (!db_result.has_value()) {
    co_return db_result.error();
}

auto db = std::move(db_result.value());
prism::Snapshot snapshot = db.CaptureSnapshot();

prism::ReadOptions read_options;
read_options.snapshot_handle = snapshot;
auto value = co_await db.GetAsync(read_options, "k");
```

## 7. Status and Future Evolution

### Completed

1. **Lane-isolated runtime model** — `db_write_executor` + `blocking_io_executor` + `compaction_executor` + optional `flush_executor` + `serial_file_executor`, with CPU continuations kept separate from blocking work
2. **CompactionController** — At most one flush and one merge per DB, with serialized publication
3. **TaskScope and structured concurrency** — `Join()`, `JoinAsync()`, chainable stop tokens, `Quarantine` and `OperationState<T>`
4. **`Env::Schedule()` / `StartThread()` migration** — DB core no longer uses them; retained as POSIX-background facility in PosixEnv
5. **SerialExecutor migration** — `AsyncWritableFile` now uses `SerialExecutor` executor for FIFO-ordered file writes
6. **Internal cancellation** — `StopSource` propagation through `TaskScope` quarantine and `CompactionController` stop tokens
7. **Backend selection and metrics** — `BackendSelect()` unifies routing; `RuntimeMetrics` provides executor-level counters
8. **Point reads** share memory probes and use asynchronous I/O on cache misses when available.

### Deferred

9. **Public cancellation API**: Expose user-facing `Cancel()` on `AsyncDB` operations.
10. **Write scheduling** can advance on flush completion and pressure relief events.
11. **Async Iterators**: Implement `AsyncIterator` to allow non-blocking range scans.
