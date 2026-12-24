# Thread Pool Scheduler Architecture

This document describes the design and implementation of the `CpuThreadPool`, Prism's CPU continuation executor for short async operations and coroutine resumes.

The `CpuThreadPool` handles **CPU continuations and non-IO work only**. Blocking synchronous operations (such as filesystem I/O, compaction, and long-running sync work) are routed to the `BlockingExecutor` or `SerialExecutor`. This split prevents blocking work from starving lightweight coroutine continuations.

## 1. Core Abstractions

Runtime components use concrete executors. Generic awaitable code stores a small `ExecutorRef` submit thunk so it can target any executor with `Submit(InlineJob)` without virtual dispatch.

### `ExecutorRef`

A non-owning submit reference:

- `Submit(job)`: Enqueue a job on the referenced executor.

### `Job`

A `Job` is an `InlineJob`, a move-only `void()` wrapper with inline storage and heap fallback for larger callables. For coroutines, this often wraps a `std::coroutine_handle<>::resume()` call.

---

## 2. Architecture Overview

Each pool owns N workers and one patrol thread. Only workers execute jobs
during normal operation. The patrol thread sleeps indefinitely while the
pool is idle.

```mermaid
flowchart LR
    Submit[Submit] --> Local[Worker queues]
    Parallel[SubmitParallel] -->|Prefer a waiting worker| Local
    Context[SubmitIn / SubmitContinuation] --> Local
    Local --> Workers[Workers]
    Workers -->|First wake after full idle| Patrol[Patrol thread]
    Patrol -->|Wake one idle peer| Workers
    Workers -->|Steal| Local
```

## 3. Task Submission Paths

| Call | Destination |
| --- | --- |
| `Submit(job)` | Same-pool workers enqueue locally. External callers use round-robin selection. |
| `SubmitParallel(job)` | Prefer a waiting worker. If none is found, use the same queue as `Submit`. |
| `SubmitIn(context, job)` | A valid same-pool context selects its worker. Other contexts use ordinary `Submit` routing. |
| `SubmitContinuation(context, job)` | Same-pool workers enqueue locally. Remote submissions prefer the captured worker or a round-robin choice and may use a sleeping neighbor. |

A worker removes a job from its ready queue before invoking it outside the
queue lock. If that job calls `Submit`, the child is ready immediately. A peer
can steal it while the parent runs, or the same worker can pick it up after
the parent returns. Neither path needs a second submission or a patrol pass.
All worker queues allow stealing, including jobs submitted through `SubmitIn`.
If every worker is occupied, queued jobs wait for capacity.

Use `Submit` for short jobs, especially when the parent will soon return.
Use `SubmitParallel` for independent work that can overlap a busy parent.
Only the parallel path searches for a waiting worker on a small submission.
When the idle count is positive it scans at most one pass, starting at the
ordinary destination. The selected queue still publishes and wakes under
its lock. Another worker can claim that queue in the meantime, and a parent
that returns quickly may steal its own child back. Neither API promises a
different thread or makes it safe to synchronously wait on a full pool.

## 4. Work discovery and patrol

A worker registers for sleep under its queue mutex and scans its peers before
waiting. Producers publish jobs and claim wakeups under that same mutex.
A queue reaching 128 jobs can share a batch with an idle peer.

The first wake from full idle requests patrol. An atomic flag retains the
request if it arrives before the patrol thread starts waiting. Repeated
requests coalesce. While any worker is active, the patrol thread sleeps
for 100 µs between checks. With an idle peer available, two consecutive
observations of the same nonempty queue prompt a wake so the peer can steal.
The idle count and queue depths are hints. They provide no consistent global
snapshot or latency guarantee.

Waiting workers also check for activity every 4 ms and rescan if a peer is
active. A worker about to block can call `NotifyBeforeBlocking()` to wake a
peer sooner. Neither mechanism preempts a running job. If every worker blocks
waiting for jobs queued on this pool, progress requires a worker to return.
Use asynchronous suspension or a separate blocking executor for such waits.

## 5. Shutdown and draining

1. Stop external submissions before destroying the pool. Debug builds assert
   on external submissions after shutdown begins.
2. Signal exit, wake the patrol thread and workers, then join them.
3. A worker may have submitted to a peer that already exited. The destroying
   thread drains all worker queues until a complete pass runs no jobs. Jobs
   can still enqueue more work during this final drain.

## 6. Exception policy

An exception escaping a job calls `std::terminate()`, both on a worker and
during the final drain on the destroying thread.

---

## 7. BlockingExecutor and SerialExecutor

While `CpuThreadPool` owns the CPU continuation pool, Prism's runtime includes two additional specialized executors managed through `AsyncRuntime`:

### BlockingExecutor

The `BlockingExecutor` runs long-running synchronous operations on a dedicated thread. Its primary consumers are:

- **Compaction** — `CompactionController` submits `BackgroundCompaction` work to the dedicated compaction executor.
- **Blocking file I/O** — reads and writes that cannot use the async `IoReactor` backend.

The blocking I/O executor also handles cold table opens and `ReadAtAsyncCallback`
completions. These callbacks can signal a waiter while the CPU pool is full.
Keep callbacks short to leave capacity for other reads. Coroutine resumption
uses the executor selected at the await site.

### SerialExecutor

Each `SerialExecutor` runs immediate jobs in FIFO order on a single thread.
The file executor serializes append and sync operations. The database write
executor uses `SerialExecutor::SubmitAfter` for write pacing and L0 slowdown.
Its worker waits for the earliest deadline and handles due retries before
more immediate work. These retries use the write executor's own timer queue
and never require a CPU pool timer thread.

---

## 8. Joining a TaskScope

`TaskScope::Submit` and `SubmitOperation` send each child to the scope's
executor as a move-only `InlineJob`. On a CPU pool the job enters a worker's
ready queue. Its inline storage holds small captures and says nothing about
which thread runs the job.

| Parent | Wait | Effect on a CPU worker |
| --- | --- | --- |
| Ordinary function | `scope.Join()` | A worker of the target CPU pool claims queued children of this scope and waits for any already running elsewhere. |
| Coroutine | `co_await scope.JoinAsync()` | A pending wait suspends the parent. The worker can return to its queue and execute children. |

Each CPU scope owns one reusable child slot and grows in blocks of 16.
The same slot links into the scope and its current worker queue. Ordinary
jobs stay in a deque. A child records the boundary between ordinary jobs
where it was submitted, so normal pops and steals preserve queue order.
Batch transfers update the owner and position under the queue and scope locks.

A joining worker can take a child from the middle in constant time once
it holds the current queue and scope locks. It retries if ownership changed.
Both a normal pop and a direct claim move the job out, unlink the slot
from both lists and make the slot reusable before running the job outside
the locks. The executing worker destroys the callable after invocation.
The scope keeps spare capacity until destruction. Large captures can
still require heap storage.

A synchronous join can run children on the parent's stack ahead of
unrelated work even when every worker is joining. Release locks needed
by children before joining. External callers and callers on another pool
wait for completion. Cyclic dependencies and arbitrary blocking calls can
still stall the pool. A scope destructor requests stop and joins, so await
the children before leaving a coroutine's scope.

Submit a batch before waiting. The last child publishes completion and
detaches all registered waiters under the join mutex. It posts their
continuations after unlocking. Another batch may start after the join
completes. Cancellation and exceptions remain visible in the quarantine.
See [coroutine usage](coroutine_api_design.md#waiting-for-a-taskscope) and
the [cooperative join experiments](benchmarks/task-join-20261224/README.md).

Database background compaction has a separate lifetime. During shutdown
`DBImpl` requests stop through `CompactionController`, waits for the active
lane to drain and calls `ControllerWaitQuiescent()` before joining threads.

---

## 9. Implementation Details

- **Memory Management**: The scheduler does not own the data captured in a `Job` lambda. Callers must ensure that any captured pointers or references (e.g., buffers for `ReadAtAsync`) remain valid until the job completes.
- **Worker Count**: By default, the pool size is `max(hardware_concurrency, 2)`.
- **Debug Hardening**:
  - `SubmitIn` validates the scheduler instance to prevent cross-pool affinity corruption.
  - `CaptureContext` uses `thread_local` storage to verify the calling thread belongs to the specific scheduler instance.
