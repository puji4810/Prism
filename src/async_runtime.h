#ifndef PRISM_ASYNC_RUNTIME_H
#define PRISM_ASYNC_RUNTIME_H

#include "io_reactor.h"
#include "scheduler.h"

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <deque>
#include <map>
#include <memory>
#include <mutex>
#include <new>
#include <semaphore>
#include <thread>
#include <type_traits>
#include <utility>
#include <vector>

namespace prism
{
	enum class BlockingExecutorRole
	{
		kGeneric,
		kBlockingIo,
		kCompaction,
	};

	struct BlockingExecutorOptions
	{
		bool enable_stealing = true;
	};

	// BlockingExecutor: sharded-queue + work-stealing thread pool.
	//
	// Architecture:
	// - N worker threads, each owning a Shard (the shared detail::WorkerShard
	//   implementation: deque + mutex + load counter + single-token sleep/wake).
	// - Submit() routes to a target shard:
	//     * Re-entrant submit from a worker of this executor -> that worker's own shard
	//       (preserves locality for recursive-submit / continuation patterns).
	//     * External submit -> round-robin via atomic submit_cursor_.
	// - WorkerLoop: pop from own shard; when empty, steal from a random peer
	//   (bounded batch from the victim's back); before sleeping, the worker
	//   registers waiting_ under its mutex and rescans every peer so a producer
	//   either observes the registration or the worker observes the backlog.
	// - Submit wakes a shard only when its worker registered sleep, and deep
	//   backlogs proactively hand a bounded batch to a sleeping peer.
	// - Shutdown: stopping_ is set, registered sleepers are woken; workers drain
	//   remaining queued work (own + stealable from peers) before exiting.
	//   Destructor joins all workers and then sequentially drains any residue
	//   (defensive).
	//
	// Public API is identical to the prior single-deque implementation:
	//   ctor(thread_count, role), dtor, Submit(Job), Empty(), IsCurrentWorker().
	// No caller depends on global FIFO ordering across the queue; with N>1 workers
	// such ordering was already non-deterministic. Lane isolation between distinct
	// BlockingExecutor instances is preserved (each instance has its own shards).
	class BlockingExecutor final
	{
	public:
		using Job = InlineJob;

		explicit BlockingExecutor(std::size_t thread_count = 1,
		    BlockingExecutorRole role = BlockingExecutorRole::kGeneric,
		    BlockingExecutorOptions options = {}, CpuThreadPool* resume_pool = nullptr);
		~BlockingExecutor();

		BlockingExecutor(const BlockingExecutor&) = delete;
		BlockingExecutor& operator=(const BlockingExecutor&) = delete;
		BlockingExecutor(BlockingExecutor&&) = delete;
		BlockingExecutor& operator=(BlockingExecutor&&) = delete;

		void Submit(Job work);
		// Execute immediately only when called re-entrantly from one of this
		// executor's workers. Returning false lets the caller construct the
		// queued fallback lazily, after the hot inline check.
		template <typename F>
		    requires(!std::is_same_v<std::decay_t<F>, Job> && std::is_invocable_r_v<void, std::decay_t<F>&>)
		bool TryRunInline(F&& work)
		{
			if (!IsCurrentWorker())
			{
				return false;
			}
			work();
			return true;
		}
		bool Empty() const;
		bool IsCurrentWorker() const noexcept;
		CpuThreadPool* DefaultResumePool() const noexcept { return resume_pool_; }
		std::size_t WorkerCount() const noexcept { return shards_.size(); }

	private:
		struct Shard: detail::WorkerShard<Job>
		{
		};

		void WorkerLoop(std::size_t worker_index);
		// Steals a bounded batch into the worker's own (empty) shard queue.
		// With before_sleep, scans every peer; otherwise tries a single victim.
		bool TrySteal(std::size_t self_index, std::uint64_t& rng_state, bool before_sleep);
		// Moves part of a deep backlog to a sleeping peer and wakes it.
		void ShareWork(std::size_t source_index);
		void WakeAll();
		static std::size_t NextVictim(std::size_t self_index, std::size_t worker_count, std::uint64_t& rng_state);

		// Backlog depth that triggers proactive sharing with a sleeping peer.
		static constexpr std::size_t kShareThreshold = 128;
		// Upper bound on one steal/share transfer, bounding lock hold time.
		static constexpr std::size_t kMaxStealBatch = 128;

		CpuThreadPool* resume_pool_;
		BlockingExecutorRole role_{ BlockingExecutorRole::kGeneric };
		BlockingExecutorOptions options_;
		std::atomic<bool> stopping_{ false };
		// Hot counters get their own lines: submit hits the cursor on every call
		// while workers update idle state on sleep transitions.
		alignas(64) std::atomic<std::size_t> submit_cursor_{ 0 };
		// Workers currently registered for sleep; lets ShareWork skip the scan.
		alignas(64) std::atomic<std::size_t> idle_workers_{ 0 };
		std::vector<std::unique_ptr<Shard>> shards_;
		std::vector<std::jthread> workers_;
	};

	class SerialExecutor final
	{
	public:
		using Job = InlineJob;

		explicit SerialExecutor(CpuThreadPool* resume_pool = nullptr,
		    std::chrono::microseconds spin_budget = std::chrono::microseconds::zero());
		~SerialExecutor();

		SerialExecutor(const SerialExecutor&) = delete;
		SerialExecutor& operator=(const SerialExecutor&) = delete;
		SerialExecutor(SerialExecutor&&) = delete;
		SerialExecutor& operator=(SerialExecutor&&) = delete;

		void Submit(Job work);
		void SubmitAfter(std::chrono::microseconds delay, Job work);
		bool Empty() const;
		bool Done() const;
		CpuThreadPool* DefaultResumePool() const noexcept { return resume_pool_; }
		bool IsCurrentWorker() const noexcept;

	private:
		void WorkerLoop();
		void WaitForFollowup(std::unique_lock<std::mutex>& lock);

		CpuThreadPool* resume_pool_;
		const std::chrono::microseconds spin_budget_;
		// Updated under mutex_. Only the bounded poll reads this unlocked.
		std::atomic<bool> polling_{ false };
		bool sleeping_ = false;
		mutable std::mutex mutex_;
		std::condition_variable cv_;
		std::deque<Job> queue_;
		std::multimap<std::chrono::steady_clock::time_point, Job> timers_;
		bool stopping_{ false };
		bool running_{ false };
		// Start after all worker state exists and join before destroying it.
		std::jthread worker_;
	};

	struct AsyncRuntimeOptions
	{
		std::size_t blocking_io_threads = 4;
		// Budget for blocking I/O, writes, compaction, optional flush and
		// ordered file operations. Zero is uncapped. The minimum is four.
		// The caller-owned CPU pool and optional reactor pump are excluded.
		std::size_t max_lane_threads = 0;
		// Briefly wait for a WAL completion or the resumed client's next
		// submission. Zero parks immediately. Other lanes always park.
		std::chrono::microseconds write_spin_budget{ 5 };
		// Share one extra builder across DBs. With fewer than five lanes,
		// compaction also handles flushes to preserve a blocking I/O worker.
		bool enable_parallel_flush = false;
	};

	class AsyncRuntime
	{
	public:
		explicit AsyncRuntime(CpuThreadPool& cpu_pool, AsyncRuntimeOptions options = {});

		AsyncRuntime(const AsyncRuntime&) = delete;
		AsyncRuntime& operator=(const AsyncRuntime&) = delete;
		AsyncRuntime(AsyncRuntime&&) = delete;
		AsyncRuntime& operator=(AsyncRuntime&&) = delete;

		CpuThreadPool& CpuExecutor() noexcept { return cpu_executor_; }
		SerialExecutor& DbWriteExecutor() noexcept { return db_write_executor_; }
		BlockingExecutor& BlockingIoExecutor() noexcept { return blocking_io_executor_; }
		BlockingExecutor& CompactionExecutor() noexcept { return compaction_executor_; }
		// Null selects the shared, cooperative compaction worker.
		BlockingExecutor* FlushExecutor() noexcept { return flush_executor_.get(); }
		SerialExecutor& SerialFileExecutor() noexcept { return serial_file_executor_; }
		IoDispatcher& Io() noexcept { return io_dispatcher_; }

		const CpuThreadPool& CpuExecutor() const noexcept { return cpu_executor_; }
		static bool IsDedicatedWorker() noexcept;
		bool IsCurrentWorker() const noexcept;
		// Number of threads owned by this runtime's lane executors
		// (blocking-io + write + compaction + optional flush + serial-file).
		std::size_t LaneThreadCount() const noexcept
		{
			return blocking_io_executor_.WorkerCount() + compaction_executor_.WorkerCount() + (flush_executor_ ? 1 : 0) + 2;
		}

	private:
		CpuThreadPool& cpu_executor_;
		SerialExecutor db_write_executor_;
		BlockingExecutor blocking_io_executor_;
		IoDispatcher io_dispatcher_;
		BlockingExecutor compaction_executor_;
		std::unique_ptr<BlockingExecutor> flush_executor_;
		SerialExecutor serial_file_executor_;
	};

} // namespace prism

#endif
