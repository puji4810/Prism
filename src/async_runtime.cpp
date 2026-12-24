#include "async_runtime.h"

#include "runtime_metrics.h"

#include <algorithm>
#include <chrono>
#include <random>
#include <utility>

namespace prism
{
	namespace
	{
		thread_local const BlockingExecutor* tls_blocking_executor = nullptr;
		thread_local const SerialExecutor* tls_serial_executor = nullptr;
		thread_local std::size_t tls_blocking_worker_index = 0;

#ifndef PRISM_RUNTIME_METRICS
		[[maybe_unused]] constexpr std::size_t kRuntimeMetricsSizeAnchor = sizeof(prism::RuntimeMetrics);
#endif

#ifdef PRISM_RUNTIME_METRICS
		void RecordRoleSubmit(BlockingExecutorRole role, std::size_t current_depth)
		{
			auto& metrics = RuntimeMetrics::Instance();
			switch (role)
			{
			case BlockingExecutorRole::kBlockingIo:
				metrics.blocking_io_jobs_submitted.fetch_add(1, std::memory_order_relaxed);
				if (current_depth > metrics.blocking_io_peak_queue_depth.load(std::memory_order_relaxed))
				{
					metrics.blocking_io_peak_queue_depth.store(current_depth, std::memory_order_relaxed);
				}
				break;
			case BlockingExecutorRole::kCompaction:
				metrics.compaction_queue_jobs_submitted.fetch_add(1, std::memory_order_relaxed);
				if (current_depth > metrics.compaction_peak_queue_depth.load(std::memory_order_relaxed))
				{
					metrics.compaction_peak_queue_depth.store(current_depth, std::memory_order_relaxed);
				}
				break;
			case BlockingExecutorRole::kGeneric:
				break;
			}
		}

		void RecordRoleCompletion(BlockingExecutorRole role, uint64_t wait_us, uint64_t exec_us)
		{
			auto& metrics = RuntimeMetrics::Instance();
			switch (role)
			{
			case BlockingExecutorRole::kBlockingIo:
				metrics.blocking_io_enqueue_wait_total_us.fetch_add(wait_us, std::memory_order_relaxed);
				metrics.blocking_io_exec_time_total_us.fetch_add(exec_us, std::memory_order_relaxed);
				metrics.blocking_io_jobs_completed.fetch_add(1, std::memory_order_relaxed);
				break;
			case BlockingExecutorRole::kCompaction:
				metrics.compaction_enqueue_wait_total_us.fetch_add(wait_us, std::memory_order_relaxed);
				metrics.compaction_exec_time_total_us.fetch_add(exec_us, std::memory_order_relaxed);
				metrics.compaction_queue_jobs_completed.fetch_add(1, std::memory_order_relaxed);
				break;
			case BlockingExecutorRole::kGeneric:
				break;
			}
		}
#endif

		constexpr std::size_t kDedicatedWorkers = 3; // Write, compaction and serial file.

		bool UseFlushWorker(const AsyncRuntimeOptions& options)
		{
			return options.enable_parallel_flush && (options.max_lane_threads == 0 || options.max_lane_threads >= kDedicatedWorkers + 2);
		}

		std::size_t BlockingIoThreads(const AsyncRuntimeOptions& options)
		{
			const auto requested = std::max<std::size_t>(1, options.blocking_io_threads);
			if (options.max_lane_threads == 0)
				return requested;
			const auto dedicated = kDedicatedWorkers + UseFlushWorker(options);
			const auto budget = std::max(options.max_lane_threads, dedicated + 1);
			return std::min(requested, budget - dedicated);
		}

		// Sleeping workers rescan peers on these idle timeouts: a worker blocked
		// inside a job cannot drain its own queue, so rescans bound how long
		// queued work can sit behind it while every peer sleeps. The busy
		// cadence applies while any worker is not registered for sleep; a fully
		// idle pool cannot gain work without a wakeup and only gets the slow tick.
		constexpr std::chrono::microseconds kBusyRescanInterval{ 20 };
		constexpr std::chrono::milliseconds kIdleRescanInterval{ 4 };

		std::uint64_t NextRandom(std::uint64_t& state) noexcept
		{
			state ^= state << 13;
			state ^= state >> 7;
			state ^= state << 17;
			return state;
		}
	}

	BlockingExecutor::BlockingExecutor(
	    std::size_t thread_count, BlockingExecutorRole role, BlockingExecutorOptions options, CpuThreadPool* resume_pool)
	    : resume_pool_(resume_pool)
	    , role_(role)
	    , options_(options)
	{
		const std::size_t actual_threads = std::max<std::size_t>(thread_count, 1);
		shards_.reserve(actual_threads);
		for (std::size_t i = 0; i < actual_threads; ++i)
		{
			shards_.push_back(std::make_unique<Shard>());
		}
		workers_.reserve(actual_threads);
		for (std::size_t i = 0; i < actual_threads; ++i)
		{
			workers_.emplace_back([this, i] { WorkerLoop(i); });
		}
	}

	BlockingExecutor::~BlockingExecutor()
	{
		if (IsCurrentWorker())
		{
			std::terminate();
		}

		stopping_.store(true, std::memory_order_release);
		WakeAll();

		for (auto& worker : workers_)
		{
			if (worker.joinable())
			{
				worker.request_stop();
				worker.join();
			}
		}
		workers_.clear();

		for (auto& shard : shards_)
		{
			Job job;
			while (shard->TryPop(job))
			{
				try
				{
					job();
				}
				catch (...)
				{
					std::terminate();
				}
			}
		}
		shards_.clear();
	}

	void BlockingExecutor::Submit(Job work)
	{
		const std::size_t worker_count = shards_.size();
		std::size_t target_index = 0;
		bool self_submit = false;

		if (tls_blocking_executor == this)
		{
			target_index = tls_blocking_worker_index;
			self_submit = true;
		}
		if (!self_submit && worker_count > 0)
		{
			target_index = submit_cursor_.fetch_add(1, std::memory_order_relaxed) % worker_count;
		}

		auto& shard = *shards_[target_index];
		auto wake = [this] { idle_workers_.fetch_sub(1, std::memory_order_relaxed); };
#ifdef PRISM_RUNTIME_METRICS
		auto submit_time = std::chrono::steady_clock::now();
		Job instrumented = [role = role_, submit_time, work = std::move(work)]() mutable {
			auto exec_start = std::chrono::steady_clock::now();
			auto wait_us = static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::microseconds>(exec_start - submit_time).count());
			work();
			auto exec_end = std::chrono::steady_clock::now();
			auto exec_us = static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::microseconds>(exec_end - exec_start).count());
			RecordRoleCompletion(role, wait_us, exec_us);
		};
		const std::size_t depth = shard.Emplace(std::move(instrumented), wake);
		RecordRoleSubmit(role_, depth);
#else
		const std::size_t depth = shard.Emplace(std::move(work), wake);
#endif
		if (depth >= kShareThreshold && idle_workers_.load(std::memory_order_relaxed) != 0)
		{
			ShareWork(target_index);
		}
	}

	bool BlockingExecutor::Empty() const
	{
		for (const auto& shard : shards_)
		{
			if (shard->Load() != 0)
			{
				return false;
			}
		}
		return true;
	}

	bool BlockingExecutor::IsCurrentWorker() const noexcept { return tls_blocking_executor == this; }

	void BlockingExecutor::ShareWork(std::size_t source_index)
	{
		if (!options_.enable_stealing)
		{
			return;
		}
		auto& source = *shards_[source_index];
		for (std::size_t offset = 1; offset < shards_.size(); ++offset)
		{
			auto& peer = *shards_[(source_index + offset) % shards_.size()];
			if (!peer.IsWaitingHint())
			{
				continue;
			}
			std::scoped_lock lock(source.mutex_, peer.mutex_);
			if (source.queue_.size() < kShareThreshold)
			{
				return;
			}
			if (!peer.IsWaitingLocked() || !peer.queue_.empty())
			{
				continue;
			}
			peer.TakeBatchFrom(source, kMaxStealBatch, [](Job&) { });
			peer.WakeIfWaitingLocked([this] { idle_workers_.fetch_sub(1, std::memory_order_relaxed); });
			return; // One useful wake per batch, never a broadcast.
		}
	}

	bool BlockingExecutor::TrySteal(std::size_t self_index, std::uint64_t& rng_state, bool before_sleep)
	{
		const std::size_t worker_count = shards_.size();
		if (!options_.enable_stealing || worker_count <= 1)
		{
			return false;
		}
#ifdef PRISM_RUNTIME_METRICS
		switch (role_)
		{
		case BlockingExecutorRole::kBlockingIo:
			RuntimeMetrics::Instance().blocking_io_steal_attempts.fetch_add(1, std::memory_order_relaxed);
			break;
		case BlockingExecutorRole::kCompaction:
		case BlockingExecutorRole::kGeneric:
			break;
		}
#endif

		const std::size_t start = (self_index + 1 + NextRandom(rng_state) % (worker_count - 1)) % worker_count;
		auto& self_shard = *shards_[self_index];
		// While active, try one victim. After registering sleep, check every peer
		// under its queue mutex: a producer either observes our registration or we
		// observe its backlog. The full scan closes the missed-wake race.
		for (std::size_t offset = 0; offset < (before_sleep ? worker_count : 1); ++offset)
		{
			const std::size_t victim_index = (start + offset) % worker_count;
			if (victim_index == self_index)
			{
				continue;
			}
			auto& victim = *shards_[victim_index];
			// Approximate-load filter: skip locking clearly-empty victims. A stale
			// zero can only delay a steal, never lose it — the idle rescan retries.
			if (victim.Load() == 0)
			{
				continue;
			}
			std::scoped_lock lock(self_shard.mutex_, victim.mutex_);
			if (!self_shard.queue_.empty())
			{
				return false; // A producer supplied local work while we checked peers.
			}
			if (victim.queue_.empty())
			{
				continue;
			}
			self_shard.TakeBatchFrom(victim, kMaxStealBatch, [](Job&) { });
			self_shard.WakeIfWaitingLocked([this] { idle_workers_.fetch_sub(1, std::memory_order_relaxed); });
#ifdef PRISM_RUNTIME_METRICS
			switch (role_)
			{
			case BlockingExecutorRole::kBlockingIo:
				RuntimeMetrics::Instance().blocking_io_steal_successes.fetch_add(1, std::memory_order_relaxed);
				break;
			case BlockingExecutorRole::kCompaction:
			case BlockingExecutorRole::kGeneric:
				break;
			}
#endif
			return true;
		}
		return false;
	}

	void BlockingExecutor::WakeAll()
	{
		for (auto& shard : shards_)
		{
			std::lock_guard lock(shard->mutex_);
			shard->WakeIfWaitingLocked([this] { idle_workers_.fetch_sub(1, std::memory_order_relaxed); });
		}
	}

	void BlockingExecutor::WorkerLoop(std::size_t worker_index)
	{
		tls_blocking_executor = this;
		tls_blocking_worker_index = worker_index;
		auto& shard = *shards_[worker_index];
		std::uint64_t rng_state = (static_cast<std::uint64_t>(worker_index) + 1) * 0x9e3779b97f4a7c15ull;

		auto run = [](Job& job) {
			try
			{
				job();
			}
			catch (...)
			{
				std::terminate();
			}
		};

		// No initial acquire: the worker scans and registers itself before
		// waiting, so a worker that was never notified still reaches the
		// rescan loop instead of blocking on a token that may never come.
		while (true)
		{
			Job job;
			if (shard.TryPop(job))
			{
				run(job);
				continue;
			}

			if (TrySteal(worker_index, rng_state, false))
			{
				continue;
			}
			{
				std::lock_guard lock(shard.mutex_);
				// Queue publication, sleep registration and notification share this
				// mutex. A submit either prevents sleeping or supplies its wake token.
				if (!shard.queue_.empty())
				{
					continue;
				}
				if (stopping_.load(std::memory_order_acquire))
				{
					break;
				}
				shard.RegisterWaitLocked([this] { idle_workers_.fetch_add(1, std::memory_order_relaxed); });
			}
			TrySteal(worker_index, rng_state, true);
			// Even a successful steal supplies a token through WakeIfWaitingLocked.
			// Consume exactly one before processing jobs or registering sleep
			// again. While any peer is not registered for sleep, rescan on the
			// busy cadence: a worker blocked inside a job cannot drain its own
			// queue, and sleeping peers never rescan, so without this a burst
			// tail could sit queued while all peers sleep.
			while (true)
			{
				const bool peers_active = idle_workers_.load(std::memory_order_relaxed) < shards_.size();
				if (shard.semaphore_.try_acquire_for(peers_active ? kBusyRescanInterval : kIdleRescanInterval))
				{
					break;
				}
				if (peers_active)
				{
					TrySteal(worker_index, rng_state, true);
				}
			}
		}

		// Shutdown drain: finish every job still reachable before exiting.
		while (true)
		{
			Job job;
			if (shard.TryPop(job))
			{
				run(job);
				continue;
			}
			if (!TrySteal(worker_index, rng_state, true))
			{
				break;
			}
		}
		tls_blocking_executor = nullptr;
		tls_blocking_worker_index = 0;
	}

	SerialExecutor::SerialExecutor(CpuThreadPool* resume_pool, std::chrono::microseconds spin_budget)
	    : resume_pool_(resume_pool)
	    , spin_budget_(spin_budget)
	    , worker_([this] { WorkerLoop(); })
	{
	}

	SerialExecutor::~SerialExecutor()
	{
		{
			std::lock_guard lock(mutex_);
			stopping_ = true;
			polling_.store(false, std::memory_order_relaxed);
		}
		cv_.notify_all();
	}

	void SerialExecutor::Submit(Job work)
	{
		bool wake;
		{
			std::lock_guard lock(mutex_);
			wake = sleeping_ && queue_.empty();
			queue_.push_back(std::move(work));
			polling_.store(false, std::memory_order_relaxed);
		}
		if (wake)
			cv_.notify_one();
	}

	void SerialExecutor::SubmitAfter(std::chrono::microseconds delay, Job work)
	{
		const auto due = std::chrono::steady_clock::now() + delay;
		bool wake;
		{
			std::lock_guard lock(mutex_);
			wake = sleeping_ && (timers_.empty() || due < timers_.begin()->first);
			timers_.emplace(due, std::move(work));
			polling_.store(false, std::memory_order_relaxed);
		}
		if (wake)
			cv_.notify_one();
	}

	void SerialExecutor::WaitForFollowup(std::unique_lock<std::mutex>& lock)
	{
		if (spin_budget_.count() <= 0 || stopping_ || !queue_.empty() || !timers_.empty())
			return;

		// Avoid competing for CPU with a saturated continuation pool.
		if (resume_pool_ && !resume_pool_->HasIdleWorkers())
			return;

		// Only after completing work, never on an idle timeout. A producer
		// ends the poll early. The mutex still publishes the job and protects
		// the final queue check and sleep registration against lost wakeups.
		polling_.store(true, std::memory_order_relaxed);
		lock.unlock();
		const auto start = std::chrono::steady_clock::now();
		while (polling_.load(std::memory_order_relaxed) && std::chrono::steady_clock::now() - start < spin_budget_)
		{
#if defined(__x86_64__) || defined(__i386__)
			__builtin_ia32_pause();
#endif
		}
		lock.lock();
		polling_.store(false, std::memory_order_relaxed);
	}

	bool SerialExecutor::Empty() const
	{
		std::lock_guard lock(mutex_);
		return queue_.empty() && timers_.empty();
	}

	bool SerialExecutor::Done() const
	{
		std::lock_guard lock(mutex_);
		return queue_.empty() && timers_.empty() && !running_;
	}

	bool SerialExecutor::IsCurrentWorker() const noexcept { return tls_serial_executor == this; }

	void SerialExecutor::WorkerLoop()
	{
		tls_serial_executor = this;
		std::unique_lock lock(mutex_);
		while (true)
		{
			Job job;
			for (;;)
			{
				// Due retries must make progress even with a busy immediate queue.
				if (!timers_.empty() && (stopping_ || timers_.begin()->first <= std::chrono::steady_clock::now()))
				{
					auto first = timers_.begin();
					job = std::move(first->second);
					timers_.erase(first);
					break;
				}
				if (!queue_.empty())
				{
					job = std::move(queue_.front());
					queue_.pop_front();
					break;
				}
				if (stopping_)
				{
					tls_serial_executor = nullptr;
					return;
				}
				sleeping_ = true;
				if (timers_.empty())
					cv_.wait(lock);
				else
					cv_.wait_until(lock, timers_.begin()->first);
				sleeping_ = false;
			}
			running_ = true;
			lock.unlock();
			try
			{
				job();
				job = { }; // Destroy captures before the next wait and outside the lock.
			}
			catch (...)
			{
				std::terminate();
			}
			lock.lock();
			running_ = false;
			WaitForFollowup(lock);
		}
	}

	AsyncRuntime::AsyncRuntime(CpuThreadPool& cpu_pool, AsyncRuntimeOptions options)
	    : cpu_executor_(cpu_pool)
	    , db_write_executor_(&cpu_pool, options.write_spin_budget)
	    , blocking_io_executor_(BlockingIoThreads(options), BlockingExecutorRole::kBlockingIo, { }, &cpu_pool)
	    , io_dispatcher_(blocking_io_executor_)
	    , compaction_executor_(1, BlockingExecutorRole::kCompaction, BlockingExecutorOptions{ .enable_stealing = false }, &cpu_pool)
	    , flush_executor_(UseFlushWorker(options) ? std::make_unique<BlockingExecutor>(1, BlockingExecutorRole::kGeneric,
	                                                    BlockingExecutorOptions{ .enable_stealing = false }, &cpu_pool)
	                                              : nullptr)
	    , serial_file_executor_(&cpu_pool)
	{
	}

	bool AsyncRuntime::IsDedicatedWorker() noexcept { return tls_blocking_executor != nullptr || tls_serial_executor != nullptr; }

	bool AsyncRuntime::IsCurrentWorker() const noexcept
	{
		return db_write_executor_.IsCurrentWorker() || blocking_io_executor_.IsCurrentWorker() || compaction_executor_.IsCurrentWorker()
		    || (flush_executor_ && flush_executor_->IsCurrentWorker()) || serial_file_executor_.IsCurrentWorker();
	}

} // namespace prism
