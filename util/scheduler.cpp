#include "scheduler.h"

#ifdef PRISM_RUNTIME_METRICS
#include "runtime_metrics.h"
#endif

#include <algorithm>
#include <cassert>
#include <chrono>

namespace prism
{
	namespace
	{
		constexpr std::size_t kMinThreads = 2;
		constexpr std::chrono::microseconds kPatrolInterval{ 100 };
		constexpr std::chrono::milliseconds kWorkerRescanInterval{ 4 };

		std::size_t DefaultThreadCount(std::size_t requested)
		{
			const std::size_t hw = std::max<std::size_t>(std::thread::hardware_concurrency(), 1);
			if (requested > 0)
				return std::max<std::size_t>(requested, kMinThreads);
			return std::max<std::size_t>(hw, kMinThreads);
		}

		std::uint64_t NextRandom(std::uint64_t& state) noexcept
		{
			state ^= state << 13;
			state ^= state >> 7;
			state ^= state << 17;
			return state;
		}
	}

	namespace detail
	{
		ChildSlot& ChildGroup::Add(InlineJob&& job, ReadyQueue& owner)
		{
			if (!free)
			{
				constexpr std::size_t kBlockSize = 16;
				auto& block = blocks.emplace_back(std::make_unique<ChildSlot[]>(kBlockSize));
				for (std::size_t i = 0; i < kBlockSize; ++i)
				{
					block[i].newer = free;
					free = &block[i];
				}
			}

			auto& slot = *free;
			free = slot.newer;
			slot.job = std::move(job);
#ifdef PRISM_RUNTIME_METRICS
			slot.stolen = false;
#endif
			slot.group = this;
			slot.owner = &owner;
			slot.older = last;
			slot.newer = nullptr;
			(last ? last->newer : first) = &slot;
			last = &slot;
			return slot;
		}

		void ChildGroup::Remove(ChildSlot& slot) noexcept
		{
			assert(slot.group == this && !slot.job);
			(slot.older ? slot.older->newer : first) = slot.newer;
			(slot.newer ? slot.newer->older : last) = slot.older;
			slot.owner = nullptr;
			slot.group = nullptr;
			slot.older = nullptr;
			slot.newer = free;
			free = &slot;
		}

		void ReadyQueue::Unlink(ChildSlot& node) noexcept
		{
			(node.prev ? node.prev->next : first) = node.next;
			(node.next ? node.next->prev : last) = node.prev;
			node.prev = node.next = nullptr;
			--children;
		}

		void ReadyQueue::emplace_back(ScopedJob child)
		{
			std::lock_guard lock(child.group.mutex);
			auto& slot = child.group.Add(std::move(child.job), *this);
			slot.position = begin + ordinary.size();
			slot.prev = last;
			(last ? last->next : first) = &slot;
			last = &slot;
			++children;
		}

		void ReadyQueue::pop_front() noexcept
		{
			if (!FirstIsChild())
			{
				ordinary.pop_front();
				++begin;
				return;
			}
			auto& slot = *first;
			std::lock_guard lock(slot.group->mutex);
			Unlink(slot);
			slot.group->Remove(slot);
		}

		void ReadyQueue::TakeBack(ReadyQueue& victim)
		{
			if (!victim.last || victim.last->position != victim.begin + victim.ordinary.size())
			{
				ordinary.push_front(std::move(victim.ordinary.back()));
				victim.ordinary.pop_back();
				--begin;
				return;
			}
			auto& slot = *victim.last;
			std::lock_guard lock(slot.group->mutex);
			victim.Unlink(slot);
			slot.owner = this;
			slot.position = begin;
			slot.next = first;
			(first ? first->prev : last) = &slot;
			first = &slot;
			++children;
		}

		// The caller holds both the worker lock and the group lock.
		void ReadyQueue::Extract(ChildSlot& slot, QueuedJob& out) noexcept
		{
			assert(slot.owner == this);
			out = std::move(slot);
			Unlink(slot);
			slot.group->Remove(slot);
		}
	}

	void CpuThreadPool::HelpChildren(detail::ChildGroup& children) noexcept
	{
		assert(current_scheduler_ == this);
		auto& self = work_threads_[current_worker_index_];
		for (;;)
		{
			// Lock order is worker(s), then group. Snapshot only the stable
			// worker identity and recheck after any concurrent steal or pop.
			std::size_t index;
			{
				std::lock_guard lock(children.mutex);
				if (!children.first)
					return;
				index = children.first->owner->worker_index;
			}
			detail::QueuedJob child;
			{
				auto& worker = work_threads_[index];
				std::lock_guard worker_lock(worker.mutex_);
				std::lock_guard group_lock(children.mutex);
				if (!children.first || children.first->owner != &worker.queue_)
					continue;
				worker.queue_.Extract(*children.first, child);
				worker.load_.store(worker.queue_.size(), std::memory_order_relaxed);
			}
			const auto budget = inline_remaining_;
			self.HandleJobCompletion(child, *this);
			inline_remaining_ = budget;
		}
	}

	CpuThreadPool::CpuThreadPool(std::size_t num_threads)
	    : work_threads_(DefaultThreadCount(num_threads))
	    , idle_workers_(0)
	{
		for (std::size_t i = 0; i < work_threads_.size(); ++i)
		{
			work_threads_[i].queue_.worker_index = i;
			work_threads_[i].Start(*this, i);
		}

		patrol_thread_ = std::jthread([this] { PatrolLoop(); });
	}

	CpuThreadPool::~CpuThreadPool()
	{
		Exit();

		patrol_thread_.join();

		// Workers drain their local queues (and may steal peer work) until empty.
		for (auto& t : work_threads_)
		{
			t.Join();
		}

		// A worker can enqueue onto a peer that has already exited. Run the
		// final drain as a pool worker so these jobs can submit more work.
		auto* prev_scheduler = current_scheduler_;
		const auto previous_worker = current_worker_index_;
		const auto previous_budget = inline_remaining_;
		current_worker_index_ = 0;
		current_scheduler_ = this;
		bool did_work;
		do
		{
			did_work = false;
			for (auto& t : work_threads_)
			{
				if (t.DrainRemaining())
					did_work = true;
			}
		} while (did_work);
		current_scheduler_ = prev_scheduler;
		current_worker_index_ = previous_worker;
		inline_remaining_ = previous_budget;
	}

	bool CpuThreadPool::IsExitRequested() const noexcept { return exit_flag_.load(std::memory_order_acquire); }

	void CpuThreadPool::Exit() noexcept
	{
		if (exit_flag_.exchange(true, std::memory_order_acq_rel))
		{
			return;
		}

		RequestPatrol();
		for (auto& t : work_threads_)
		{
			t.WakeIfWaiting(*this);
		}
	}

	bool CpuThreadPool::ShouldAcceptSubmitDuringShutdown() const noexcept { return !IsExitRequested() || (current_scheduler_ == this); }

	void CpuThreadPool::RequestPatrol() noexcept
	{
		// Retain a wake that arrives before the patrol thread parks. One
		// pending request covers all subsequent wakes until it is consumed.
		if (!patrol_requested_.exchange(true, std::memory_order_release))
			patrol_requested_.notify_one();
	}

	void CpuThreadPool::Submit(Job job) { SubmitJob(std::move(job)); }

	void CpuThreadPool::SubmitIn(Context ctx, Job job) { SubmitInJob(ctx, std::move(job)); }

	std::size_t CpuThreadPool::ChooseContinuationWorker(Context preferred)
	{
		const auto index = preferred.scheduler_ == this && preferred.worker_index_ < work_threads_.size() ? preferred.worker_index_
		                                                                                                  : ChooseSubmissionWorker();
		// A sleep flag is only a hint. Enqueue checks it under the queue mutex
		// and owns the wake token. Probe one neighbor to bound migration costs.
		if (!work_threads_[index].IsWaitingHint())
		{
			const auto peer = index + 1 == work_threads_.size() ? 0 : index + 1;
			if (work_threads_[peer].IsWaitingHint())
				return peer;
		}
		return index;
	}

	std::size_t CpuThreadPool::ChooseSubmissionWorker()
	{
		return submit_cursor_.fetch_add(1, std::memory_order_relaxed) % work_threads_.size();
	}

	std::size_t CpuThreadPool::PreferIdleWorker(std::size_t fallback) const noexcept
	{
		if (!HasIdleWorkers())
			return fallback;

		// Hints only choose a queue. Emplace still owns publication and wakeup
		// under that queue's lock if another submitter races us.
		auto index = fallback;
		do
		{
			if (work_threads_[index].IsWaitingHint())
				return index;
			if (++index == work_threads_.size())
				index = 0;
		} while (index != fallback);
		return fallback;
	}

	std::size_t CpuThreadPool::InspectBacklog(std::size_t previous)
	{
		const auto count = work_threads_.size();
		if (!HasIdleWorkers())
			return count;

		for (std::size_t i = 0; i < count; ++i)
		{
			if (work_threads_[i].Load() == 0)
				continue;
			// Give short-lived local work a chance to finish. Two observations
			// of the same nonempty queue are a hint to wake one potential thief.
			if (i == previous)
				WakePeer(i);
			return i;
		}
		return count;
	}

	void CpuThreadPool::PatrolLoop()
	{
		const auto count = work_threads_.size();
		auto previous = count;
		while (!IsExitRequested())
		{
			if (idle_workers_.load(std::memory_order_relaxed) == count)
			{
				previous = count;
				patrol_requested_.wait(false, std::memory_order_acquire);
				// Acquire even merged requests, then recheck exit and activity.
				patrol_requested_.exchange(false, std::memory_order_acquire);
				continue;
			}

			std::this_thread::sleep_for(kPatrolInterval);
			if (!IsExitRequested())
				previous = InspectBacklog(previous);
		}
	}

	void CpuThreadPool::WorkThread::Start(CpuThreadPool& scheduler, std::size_t worker_index)
	{
		thread_ = std::jthread([this, &scheduler, worker_index] { Consume(scheduler, worker_index); });
	}

	void CpuThreadPool::WorkThread::Join()
	{
		if (thread_.joinable())
		{
			thread_.join();
		}
	}

	bool CpuThreadPool::WorkThread::DrainRemaining() noexcept
	{
		// Called from destructor after thread has been joined — no concurrent access.
		bool did_work = false;
		while (!queue_.empty())
		{
			auto job = std::move(queue_.front().job);
			queue_.pop_front();
			load_.store(queue_.size(), std::memory_order_relaxed);
			try
			{
				inline_remaining_ = kInlineBudget;
				job();
			}
			catch (...)
			{
				std::terminate();
			}
			did_work = true;
		}
		return did_work;
	}

	std::thread::id CpuThreadPool::WorkThread::Id() const { return thread_.get_id(); }

	void CpuThreadPool::WorkThread::WakeIfWaitingLocked(CpuThreadPool& scheduler)
	{
		Shard::WakeIfWaitingLocked([&scheduler] { scheduler.LeaveIdle(); });
	}

	void CpuThreadPool::WorkThread::WakeIfWaiting(CpuThreadPool& scheduler)
	{
		std::lock_guard lock(mutex_);
		WakeIfWaitingLocked(scheduler);
	}

	void CpuThreadPool::NotifyBeforeBlocking()
	{
		if (current_scheduler_ != this)
			return;

		const auto index = current_worker_index_;
		if (work_threads_[index].Load() == 0 || !HasIdleWorkers())
			return;

		WakePeer(index);
	}

	void CpuThreadPool::WakePeer(std::size_t index)
	{
		// The peer runs its usual steal scan after consuming the wake token.
		for (std::size_t offset = 1; offset < work_threads_.size(); ++offset)
		{
			auto& peer = work_threads_[(index + offset) % work_threads_.size()];
			if (!peer.IsWaitingHint())
				continue;
			std::lock_guard lock(peer.mutex_);
			if (!peer.IsWaitingLocked())
				continue;
			peer.WakeIfWaitingLocked(*this);
			return;
		}
	}

	void CpuThreadPool::ShareWork(std::size_t worker_index)
	{
		auto& source = work_threads_[worker_index];
		for (std::size_t offset = 1; offset < work_threads_.size(); ++offset)
		{
			auto& peer = work_threads_[(worker_index + offset) % work_threads_.size()];
			if (!peer.IsWaitingHint())
				continue;
			std::scoped_lock lock(source.mutex_, peer.mutex_);
			if (source.queue_.size() < kShareThreshold)
				return;
			if (!peer.IsWaitingLocked() || !peer.queue_.empty())
				continue;
			peer.TakeBatchFrom(source);
			peer.WakeIfWaitingLocked(*this);
			return; // One useful wake per batch, never a broadcast.
		}
	}

	void CpuThreadPool::WorkThread::TakeBatchFrom(WorkThread& victim)
	{
		// All jobs (including SubmitIn) are movable. Bound lock hold time and
		// preserve order within the transferred batch without a temporary vector.
		Shard::TakeBatchFrom(victim, kShareThreshold, [](QueuedJob& moved) {
#ifdef PRISM_RUNTIME_METRICS
			moved.stolen = true;
#else
			(void)moved;
#endif
		});
	}

	bool CpuThreadPool::WorkThread::TrySteal(
	    CpuThreadPool& scheduler, std::size_t worker_index, std::uint64_t& rng_state, bool before_sleep)
	{
		const auto count = scheduler.work_threads_.size();
		const auto start = (worker_index + 1 + NextRandom(rng_state) % (count - 1)) % count;
		// Try one victim while active. After registering sleep, scan every
		// peer and verify promising load hints under the queue locks.
		for (std::size_t offset = 0; offset < (before_sleep ? count : 1); ++offset)
		{
			const auto victim_index = (start + offset) % count;
			if (victim_index == worker_index)
				continue;
#ifdef PRISM_RUNTIME_METRICS
			RuntimeMetrics::Instance().steal_attempts.fetch_add(1, std::memory_order_relaxed);
#endif
			auto& victim = scheduler.work_threads_[victim_index];
			// Approximate-load filter: skip locking clearly-empty victims. A stale
			// zero can only delay a steal, never lose it — the idle rescan retries.
			if (victim.Load() == 0)
				continue;
			std::scoped_lock lock(mutex_, victim.mutex_);
			if (!queue_.empty())
				return false; // A producer supplied local work while we checked peers.
			if (victim.queue_.empty())
				continue;
			TakeBatchFrom(victim);
			WakeIfWaitingLocked(scheduler);
#ifdef PRISM_RUNTIME_METRICS
			RuntimeMetrics::Instance().steal_successes.fetch_add(1, std::memory_order_relaxed);
#endif
			return true;
		}
		return false;
	}

	bool CpuThreadPool::WorkThread::HandleJobCompletion(QueuedJob& job, CpuThreadPool& scheduler) noexcept
	{
		try
		{
			inline_remaining_ = InlineBudgetFor(Load());
			job.job();
		}
		catch (...)
		{
			std::terminate();
		}

#ifdef PRISM_RUNTIME_METRICS
		if (job.stolen)
		{
			RuntimeMetrics::Instance().stolen_jobs_completed.fetch_add(1, std::memory_order_relaxed);
		}
		else
		{
			RuntimeMetrics::Instance().worker_local_jobs_completed.fetch_add(1, std::memory_order_relaxed);
		}
#endif

		if (scheduler.IsExitRequested())
		{
			std::lock_guard lock(mutex_);
			return queue_.empty();
		}
		return false;
	}

	void CpuThreadPool::WorkThread::Consume(CpuThreadPool& scheduler, std::size_t worker_index) noexcept
	{
		// Register this thread with the scheduler instance so CaptureContext() can validate.
		current_scheduler_ = &scheduler;
		current_worker_index_ = worker_index;
		std::uint64_t rng_state = (static_cast<std::uint64_t>(worker_index) + 1) * 0x9e3779b97f4a7c15ull;

		// No initial acquire: the worker scans and registers itself before
		// waiting, so a worker that was never notified still reaches the
		// rescan loop instead of blocking on a token that may never come.
		while (true)
		{
			QueuedJob queued;
			if (TryPop(queued))
			{
				if (HandleJobCompletion(queued, scheduler))
					break;
				continue;
			}

			if (TrySteal(scheduler, worker_index, rng_state, false))
				continue;
			{
				std::lock_guard lock(mutex_);
				// Queue publication, sleep registration and notification share this
				// mutex. A submit either prevents sleeping or supplies its wake token.
				if (!queue_.empty())
					continue;
				if (scheduler.IsExitRequested())
					break;
				RegisterWaitLocked([&scheduler] { scheduler.idle_workers_.fetch_add(1, std::memory_order_relaxed); });
			}
			TrySteal(scheduler, worker_index, rng_state, true);
			// Even a successful steal supplies a token through WakeIfWaitingLocked.
			// Consume exactly one before processing jobs or registering sleep again.
			// Keep a slow fallback if the patrol thread is delayed. Check
			// activity after each timeout so a newly busy peer gets this scan.
			while (!semaphore_.try_acquire_for(kWorkerRescanInterval))
			{
				if (scheduler.idle_workers_.load(std::memory_order_relaxed) < scheduler.work_threads_.size())
					TrySteal(scheduler, worker_index, rng_state, true);
			}
		}

		// Clear thread-local state when worker exits.
		current_scheduler_ = nullptr;
		current_worker_index_ = 0;
	}

#ifdef PRISM_RUNTIME_METRICS
	void CpuThreadPool::RecordForegroundFastPathSubmit() noexcept
	{
		RuntimeMetrics::Instance().foreground_fastpath_submits.fetch_add(1, std::memory_order_relaxed);
	}
#endif

}
