#ifndef PRISM_SCHEDULER_H
#define PRISM_SCHEDULER_H

#include <algorithm>
#include <atomic>
#include <cassert>
#include <concepts>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <deque>
#include <functional>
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
	class InlineJob
	{
	public:
		static constexpr std::size_t kInlineBytes = 128;

		InlineJob() noexcept = default;

		template <typename F>
		    requires(!std::is_same_v<std::decay_t<F>, InlineJob> && std::is_invocable_r_v<void, std::decay_t<F>&>)
		InlineJob(F&& f)
		{
			using Fn = std::decay_t<F>;
			Emplace<Fn>(std::forward<F>(f));
		}

		InlineJob(const InlineJob&) = delete;
		InlineJob& operator=(const InlineJob&) = delete;

		InlineJob(InlineJob&& other) noexcept { MoveFrom(std::move(other)); }

		InlineJob& operator=(InlineJob&& other) noexcept
		{
			if (this != &other)
			{
				Reset();
				MoveFrom(std::move(other));
			}
			return *this;
		}

		~InlineJob() { Reset(); }

		explicit operator bool() const noexcept { return invoke_ != nullptr; }

		void operator()()
		{
			assert(invoke_ != nullptr);
			invoke_(ptr_);
		}

	private:
		using InvokeFn = void (*)(void*);
		using DestroyFn = void (*)(void*) noexcept;
		using DeleteFn = void (*)(void*) noexcept;
		using MoveFn = void (*)(void*, void*) noexcept;

		template <typename Fn>
		static constexpr bool kUseInlineStorage
		    = sizeof(Fn) <= kInlineBytes && alignof(Fn) <= alignof(std::max_align_t) && std::is_nothrow_move_constructible_v<Fn>;

		void* StoragePtr() noexcept { return static_cast<void*>(storage_); }
		const void* StoragePtr() const noexcept { return static_cast<const void*>(storage_); }

		template <typename Fn, typename F>
		void Emplace(F&& f)
		{
			invoke_ = [](void* ptr) { (*static_cast<Fn*>(ptr))(); };
			destroy_ = [](void* ptr) noexcept { std::destroy_at(static_cast<Fn*>(ptr)); };
			delete_ = [](void* ptr) noexcept { delete static_cast<Fn*>(ptr); };
			move_ = [](void* src, void* dst) noexcept { std::construct_at(static_cast<Fn*>(dst), std::move(*static_cast<Fn*>(src))); };

			if constexpr (kUseInlineStorage<Fn>)
			{
				ptr_ = StoragePtr();
				std::construct_at(static_cast<Fn*>(ptr_), std::forward<F>(f));
				heap_allocated_ = false;
			}
			else
			{
				ptr_ = new Fn(std::forward<F>(f));
				heap_allocated_ = true;
			}
		}

		void Reset() noexcept
		{
			if (invoke_ == nullptr)
			{
				return;
			}
			if (heap_allocated_)
			{
				delete_(ptr_);
			}
			else
			{
				destroy_(ptr_);
			}
			ptr_ = nullptr;
			invoke_ = nullptr;
			destroy_ = nullptr;
			delete_ = nullptr;
			move_ = nullptr;
			heap_allocated_ = false;
		}

		void MoveFrom(InlineJob&& other) noexcept
		{
			ptr_ = nullptr;
			invoke_ = other.invoke_;
			destroy_ = other.destroy_;
			delete_ = other.delete_;
			move_ = other.move_;
			heap_allocated_ = other.heap_allocated_;

			if (other.invoke_ == nullptr)
			{
				return;
			}

			if (other.heap_allocated_)
			{
				ptr_ = other.ptr_;
				other.ptr_ = nullptr;
			}
			else
			{
				ptr_ = StoragePtr();
				move_(other.ptr_, ptr_);
				other.destroy_(other.ptr_);
			}

			other.invoke_ = nullptr;
			other.destroy_ = nullptr;
			other.delete_ = nullptr;
			other.move_ = nullptr;
			other.heap_allocated_ = false;
		}

		alignas(std::max_align_t) std::byte storage_[kInlineBytes];
		void* ptr_{ nullptr };
		InvokeFn invoke_{ nullptr };
		DestroyFn destroy_{ nullptr };
		DeleteFn delete_{ nullptr };
		MoveFn move_{ nullptr };
		bool heap_allocated_{ false };
	};

	struct ExecutorRef
	{
		using Job = InlineJob;

		void* executor = nullptr;
		void (*submit)(void*, Job&&) = nullptr;

		ExecutorRef() = default;

		template <typename Executor>
		    requires(!std::is_same_v<std::decay_t<Executor>, ExecutorRef>)
		explicit ExecutorRef(Executor& target)
		    : executor(&target)
		    , submit(&Dispatch<Executor>)
		{
		}

		void Submit(Job&& job) const { submit(executor, std::move(job)); }

		template <typename Executor>
		Executor* As() const noexcept
		{
			return submit == &Dispatch<Executor> ? static_cast<Executor*>(executor) : nullptr;
		}

	private:
		template <typename Executor>
		static void Dispatch(void* ptr, Job&& job)
		{
			static_cast<Executor*>(ptr)->Submit(std::move(job));
		}
	};

	namespace detail
	{
		// QueuedJob: queue element for worker shards. The stolen flag is only
		// present under PRISM_RUNTIME_METRICS so the hot path stays identical.
		struct QueuedJob
		{
			QueuedJob() = default;
			template <typename F>
			explicit QueuedJob(F&& fn)
			    : job(std::forward<F>(fn))
			{
			}

			InlineJob job;
#ifdef PRISM_RUNTIME_METRICS
			bool stolen{ false };
#endif
		};

		struct ChildGroup;
		struct ReadyQueue;
		// Worker locks protect queue links and position. The group lock
		// protects scope links, free slots and the current owner.
		struct ChildSlot: QueuedJob
		{
			struct QueueLinks
			{
				ChildSlot* prev = nullptr;
				ChildSlot* next = nullptr;
				std::size_t position = 0;
			} queue;

			struct ScopeLinks
			{
				ChildSlot* older = nullptr;
				ChildSlot* newer = nullptr;
				ReadyQueue* owner = nullptr;
				ChildGroup* group = nullptr;
			} scope;
		};

		struct ChildGroup
		{
			std::mutex mutex;
			ChildSlot* first = nullptr;
			ChildSlot* last = nullptr;

			ChildSlot& Add(InlineJob&& job, ReadyQueue& owner);
			void Remove(ChildSlot& slot) noexcept;

		private:
			ChildSlot local;
			ChildSlot* free = &local;
			std::vector<std::unique_ptr<ChildSlot[]>> blocks;
		};

		struct ScopedJob
		{
			ChildGroup& group;
			InlineJob&& job;
		};

		// A slot's position is the boundary between ordinary jobs at
		// submission. Equal positions follow list order. Only equality is
		// needed, so unsigned wraparound also works for pushes at the front.
		struct ReadyQueue
		{
			std::size_t worker_index = 0;
			std::size_t size() const noexcept { return ordinary.size() + children; }
			bool empty() const noexcept { return !first && ordinary.empty(); }
			QueuedJob& front() noexcept
			{
				if (FirstIsChild())
					return *first;
				return ordinary.front();
			}

			template <typename F>
			void emplace_back(F&& fn)
			{
				ordinary.emplace_back(std::forward<F>(fn));
			}

			void emplace_back(ScopedJob child);
			void pop_front() noexcept;
			void TakeBack(ReadyQueue& victim);
			void Extract(ChildSlot& slot, QueuedJob& out) noexcept;

		private:
			bool FirstIsChild() const noexcept { return first && first->queue.position == begin; }
			void Unlink(ChildSlot& node) noexcept;
			std::deque<QueuedJob> ordinary;
			std::size_t begin = 0;
			std::size_t children = 0;
			ChildSlot* first = nullptr;
			ChildSlot* last = nullptr;
		};

		// WorkerShard<Element>: the shared worker-queue mechanics used by
		// CpuThreadPool::WorkThread and BlockingExecutor::Shard.
		//
		// - queue_ is protected by mutex_; load_ mirrors queue_.size() and is
		//   published only while holding mutex_, so a concurrent pop can never
		//   underflow a not-yet-published push.
		// - waiting_/semaphore_ form a single-token sleep protocol: a worker
		//   registers waiting_ under mutex_ before its final work scan; a
		//   producer that observes waiting_ releases exactly one token. Wakeups
		//   cost one release per sleep transition, not one token per queued job.
		//   Workers start unregistered: the worker thread itself performs the
		//   first scan before registering, so a worker that has never been
		//   notified still reaches the rescan wait instead of blocking on a
		//   token that may never come.
		// - TakeBatchFrom moves a bounded batch between two locked shards and is
		//   shared by work stealing and proactive backlog sharing.
		template <typename Element, typename Queue = std::deque<Element>>
		struct alignas(64) WorkerShard
		{
			std::mutex mutex_;
			Queue queue_;
			std::atomic<std::size_t> load_{ 0 };

		private:
			std::atomic<bool> waiting_{ false };

			// Called under mutex_ for a registered waiter. Account for the wake
			// before releasing the token that lets the worker register again.
			std::size_t ClaimWakeupLocked(std::atomic<std::size_t>& idle_workers) noexcept
			{
				waiting_.store(false, std::memory_order_relaxed);
				const auto prev_idle = idle_workers.fetch_sub(1, std::memory_order_relaxed);
				assert(prev_idle != 0);
				return prev_idle;
			}

		public:
			std::binary_semaphore semaphore_{ 0 };

			std::size_t Load() const noexcept { return load_.load(std::memory_order_relaxed); }

			// May be stale. Use only for scheduling decisions outside mutex_.
			bool IsWaitingHint() const noexcept { return waiting_.load(std::memory_order_relaxed); }

			// Wake operations return the idle count before the claim, or zero
			// when no worker was woken. The pool can request patrol after unlock.
			std::size_t WakeIfWaitingLocked(std::atomic<std::size_t>& idle_workers) noexcept
			{
				if (!waiting_.load(std::memory_order_relaxed))
					return 0;
				const auto prev_idle = ClaimWakeupLocked(idle_workers);
				semaphore_.release();
				return prev_idle;
			}

			// Only opportunistic scans may skip a peer based on a stale hint.
			std::size_t TryWake(std::atomic<std::size_t>& idle_workers) noexcept
			{
				if (!IsWaitingHint())
					return 0;
				std::lock_guard lock(mutex_);
				return WakeIfWaitingLocked(idle_workers);
			}

			// Share at most one batch. The source may have drained or the peer
			// may have been woken between the hint and acquiring both locks.
			template <typename PeerAt, typename TakeBatch>
			std::size_t ShareWork(std::size_t index, std::size_t count, std::size_t threshold, PeerAt peer_at, TakeBatch take_batch,
			    std::atomic<std::size_t>& idle_workers)
			{
				for (std::size_t offset = 1; offset < count; ++offset)
				{
					auto& peer = peer_at((index + offset) % count);
					if (!peer.IsWaitingHint())
						continue;
					std::scoped_lock lock(mutex_, peer.mutex_);
					if (queue_.size() < threshold)
						return 0;
					if (!peer.waiting_.load(std::memory_order_relaxed) || !peer.queue_.empty())
						continue;
					take_batch(peer);
					const auto prev_idle = peer.ClaimWakeupLocked(idle_workers);
					peer.semaphore_.release();
					return prev_idle;
				}
				return 0;
			}

			void RegisterWaitLocked(std::atomic<std::size_t>& idle_workers) noexcept
			{
				assert(!waiting_.load(std::memory_order_relaxed));
				waiting_.store(true, std::memory_order_relaxed);
				idle_workers.fetch_add(1, std::memory_order_relaxed);
			}

			struct EmplaceResult
			{
				std::size_t depth;
				std::size_t prev_idle; // Zero if no wake was needed.
			};

			template <typename F>
			EmplaceResult Emplace(F&& element, std::atomic<std::size_t>& idle_workers)
			{
				std::unique_lock lock(mutex_);
				queue_.emplace_back(std::forward<F>(element));
				const std::size_t depth = queue_.size();
				load_.store(depth, std::memory_order_relaxed);
				if (!waiting_.load(std::memory_order_relaxed))
					return { .depth = depth, .prev_idle = 0 };

				const auto prev_idle = ClaimWakeupLocked(idle_workers);
				// A resumed continuation can pop immediately on wakeup.
				lock.unlock();
				semaphore_.release();
				return { .depth = depth, .prev_idle = prev_idle };
			}

			bool TryPop(Element& out)
			{
				std::lock_guard lock(mutex_);
				if (queue_.empty())
				{
					return false;
				}
				out = std::move(queue_.front());
				queue_.pop_front();
				load_.store(queue_.size(), std::memory_order_relaxed);
				return true;
			}

			// Caller must hold both mutexes; this shard's queue must be empty.
			// Moves up to max_batch elements (bounded by half the victim) from the
			// victim's back to this front, preserving order within the batch.
			template <typename MarkMoved>
			void TakeBatchFrom(WorkerShard& victim, std::size_t max_batch, MarkMoved&& mark_moved)
			{
				assert(queue_.empty() && !victim.queue_.empty());
				const std::size_t count = std::min(max_batch, std::max<std::size_t>(1, victim.queue_.size() / 2));
				for (std::size_t i = 0; i < count; ++i)
				{
					if constexpr (requires { queue_.TakeBack(victim.queue_); })
						queue_.TakeBack(victim.queue_);
					else
					{
						queue_.push_front(std::move(victim.queue_.back()));
						victim.queue_.pop_back();
					}
					mark_moved(queue_.front());
				}
				victim.load_.store(victim.queue_.size(), std::memory_order_relaxed);
				load_.store(queue_.size(), std::memory_order_relaxed);
			}
		};
	}

	enum class SubmitPolicy
	{
		Default,
		PreferIdle
	};

	// CPU jobs run on N workers with stealable local queues. Submit keeps
	// nested work local and distributes external submissions round-robin.
	// A patrol thread wakes idle peers when work persists on a busy worker's
	// queue. Stop external submissions before destruction. Shutdown drains
	// re-entrant work. Exceptions escaping a job call std::terminate.
	class CpuThreadPool
	{
	public:
		// Context: Opaque handle to a worker thread, captured by CaptureContext().
		// Used for affinity-based task submission (SubmitIn).
		class Context
		{
			friend class CpuThreadPool;

		public:
			Context() = default;
			bool operator==(const Context& rhs) const = default;

			// Returns true if this context was captured from a worker thread of its scheduler instance.
			bool IsValid() const noexcept { return scheduler_ != nullptr; }

		private:
			explicit Context(const CpuThreadPool* scheduler, std::size_t worker_index)
			    : scheduler_(scheduler)
			    , worker_index_(worker_index)
			{
			}

			const CpuThreadPool* scheduler_{ nullptr };
			std::size_t worker_index_{ 0 };
		};

		using Job = InlineJob;

		// Constructs thread pool with `num_threads` workers.
		// If num_threads == 0, defaults to max(hardware_concurrency, kMinThreads).
		// If num_threads > 0, uses exactly max(num_threads, kMinThreads) workers.

		explicit CpuThreadPool(std::size_t num_threads = 0);
		~CpuThreadPool();

		CpuThreadPool(const CpuThreadPool&) = delete;
		CpuThreadPool& operator=(const CpuThreadPool&) = delete;
		CpuThreadPool(CpuThreadPool&&) = delete;
		CpuThreadPool& operator=(CpuThreadPool&&) = delete;

		// Captures current thread context for SubmitIn().
		// Returns a valid Context only if called from a worker thread of THIS scheduler instance.
		// Returns an invalid Context if called from any other thread (including workers of other schedulers).
		Context CaptureContext() const noexcept { return current_scheduler_ == this ? Context(this, current_worker_index_) : Context{ }; }
		static CpuThreadPool* Current() noexcept { return current_scheduler_; }

		// A job shares its budget across nested awaits. Sample pressure only
		// at job boundaries and on exhaustion, never on each hot read.
		static constexpr std::size_t kInlineBudget = 64;
		static constexpr std::size_t kContendedBudget = 16;

		// Bound how long the other runnable chains wait for their next turn.
		// Keep a minimum of four inline completions to amortize a queue trip.
		static constexpr std::size_t InlineBudgetFor(std::size_t pending) noexcept
		{
			if (pending == 0)
				return kInlineBudget;
			if (pending == 1)
				return kContendedBudget;
			return pending < 4 ? kContendedBudget / 2 : kContendedBudget / 4;
		}

		bool TryConsumeInlineBudget() const noexcept
		{
			if (current_scheduler_ != this)
				return false;
			if (inline_remaining_ == 0) [[unlikely]]
			{
				if (work_threads_[current_worker_index_].Load() != 0)
					return false;
				inline_remaining_ = kInlineBudget;
			}
			--inline_remaining_;
			return true;
		}

		// Keep cooperative yields FIFO on this worker. Remote completions
		// can use a sleeping peer when the preferred worker is occupied.
		template <typename F>
		    requires std::constructible_from<Job, F&&>
		void SubmitContinuation(Context preferred, F&& job)
		{
			assert(ShouldAcceptSubmitDuringShutdown());
			const auto index = current_scheduler_ == this ? current_worker_index_ : ChooseContinuationWorker(preferred);
			EmplaceToWorker(std::forward<F>(job), index);
		}

		// PreferIdle searches for a waiting worker before falling back to
		// the default queue. Both policies enqueue stealable jobs.
		template <SubmitPolicy Policy = SubmitPolicy::Default, typename F>
		    requires std::constructible_from<Job, F&&>
		void Submit(F&& job)
		{
			SubmitImpl<Policy>(std::forward<F>(job));
		}

		// Submit job with best-effort same-worker affinity (for cache locality).
		//
		// When ctx was captured from a worker of THIS scheduler instance,
		// the job is pushed directly to that exact worker's local queue. The job remains
		// stealable — other workers may steal it under load, but the affinity-push
		// maximizes the chance the same-worker executes it.
		//
		// Invalid or foreign contexts use the ordinary Submit routing.
		//
		// During shutdown: only worker re-entrant SubmitIn calls are accepted
		// (identical to Submit policy — see ShouldAcceptSubmitDuringShutdown).
		template <typename F>
		    requires std::constructible_from<Job, F&&>
		void SubmitIn(Context ctx, F&& job)
		{
			assert(ShouldAcceptSubmitDuringShutdown());

			if (ctx.scheduler_ == this && ctx.worker_index_ < work_threads_.size())
			{
				EmplaceToWorker(std::forward<F>(job), ctx.worker_index_);
				return;
			}

#ifndef NDEBUG
			std::fprintf(stderr,
			    "[prism::scheduler] SubmitIn context mismatch: this=%p ctx.scheduler_=%p ctx.worker_index_=%zu."
			    " Falling back to Submit().\n",
			    static_cast<const void*>(this), static_cast<const void*>(ctx.scheduler_), ctx.worker_index_);
#endif
			Submit(std::forward<F>(job));
		}

		// Before blocking a pool worker, ask one sleeping peer to steal queued work.
		// Best effort. Calls from outside this pool have no effect.
		void NotifyBeforeBlocking();

		// Returns the number of worker threads in the pool.
		std::size_t WorkerCount() const { return work_threads_.size(); }
		// Pressure hint only. Never use this observation to skip a wake.
		bool HasIdleWorkers() const noexcept { return idle_workers_.load(std::memory_order_relaxed) != 0; }

	private:
		friend class TaskScope;

		void SubmitScoped(detail::ChildGroup& children, Job&& job)
		{
			SubmitImpl(detail::ScopedJob{ .group = children, .job = std::move(job) });
		}

		void HelpChildren(detail::ChildGroup& children) noexcept;

		// WorkThread: Worker with its own task queue.
		// Consumes tasks from its queue and steals from peers under load.
		// Queue, sleep/wake and batch-transfer mechanics come from the shared
		// detail::WorkerShard implementation.
		class alignas(64) WorkThread: public detail::WorkerShard<detail::QueuedJob, detail::ReadyQueue>
		{
			friend class CpuThreadPool;

		public:
			using QueuedJob = detail::QueuedJob;

			WorkThread() = default;
			~WorkThread() = default;

			WorkThread(const WorkThread&) = delete;
			WorkThread& operator=(const WorkThread&) = delete;
			WorkThread(WorkThread&&) = delete;
			WorkThread& operator=(WorkThread&&) = delete;

			void Start(CpuThreadPool& scheduler, std::size_t worker_index);
			void Join();
			std::thread::id Id() const;

			// DrainRemaining: Execute all tasks left in queue after thread has stopped.
			// Called from destructor after Join(), so no concurrency.
			// Returns true if any tasks were drained.
			bool DrainRemaining() noexcept;

		private:
			using Shard = detail::WorkerShard<QueuedJob, detail::ReadyQueue>;

			void Consume(CpuThreadPool& scheduler, std::size_t worker_index) noexcept;
			bool TrySteal(CpuThreadPool& scheduler, std::size_t worker_index, std::uint64_t& rng_state, bool before_sleep);
			// Both queue mutexes must be held; destination must be empty.
			void TakeBatchFrom(WorkThread& victim);
			bool HandleJobCompletion(QueuedJob& job, CpuThreadPool& scheduler) noexcept;

			std::jthread thread_{ };
		};

		template <typename F>
		void EmplaceToWorker(F&& job, std::size_t worker_index)
		{
			assert(worker_index < work_threads_.size());
			const auto [depth, prev_idle] = work_threads_[worker_index].Emplace(std::forward<F>(job), idle_workers_);
			MaybeRequestPatrol(prev_idle);
			if (depth >= kShareThreshold && HasIdleWorkers())
				ShareWork(worker_index);
		}
		// Amortize queue transfer and wake costs; small fan-outs retain locality.
		static constexpr std::size_t kShareThreshold = 128;
		void ShareWork(std::size_t worker_index);
		std::size_t ChooseSubmissionWorker();
		std::size_t PreferIdleWorker(std::size_t fallback) const noexcept;
		std::size_t ChooseContinuationWorker(Context preferred);

		// Only the first worker leaving an all-idle pool needs to restart patrol.
		void MaybeRequestPatrol(std::size_t prev_idle) noexcept
		{
			if (prev_idle == work_threads_.size())
				RequestPatrol();
		}

		void RequestPatrol() noexcept;
		void PatrolLoop();
		std::size_t InspectBacklog(std::size_t previous);
		void WakePeer(std::size_t owner);

		bool IsExitRequested() const noexcept;
		void Exit() noexcept;

		// ShouldAcceptSubmitDuringShutdown: gate that permits only worker
		//   re-entrant submits after exit_flag_ is set.
		bool ShouldAcceptSubmitDuringShutdown() const noexcept;

		template <SubmitPolicy Policy = SubmitPolicy::Default, typename F>
		void SubmitImpl(F&& job)
		{
			assert(ShouldAcceptSubmitDuringShutdown());
			auto index = current_scheduler_ == this ? current_worker_index_ : ChooseSubmissionWorker();
			if constexpr (Policy == SubmitPolicy::PreferIdle)
				index = PreferIdleWorker(index);
			EmplaceToWorker(std::forward<F>(job), index);
#ifdef PRISM_RUNTIME_METRICS
			RecordForegroundFastPathSubmit();
#endif
		}

		std::vector<WorkThread> work_threads_;
		// Workers currently registered for sleep. Updated only when waiting_
		// transitions under that worker's queue mutex.
		std::atomic<std::size_t> idle_workers_;
		std::atomic<std::size_t> submit_cursor_{ 0 };

		std::jthread patrol_thread_;
		std::atomic<bool> exit_flag_{ false };
		std::atomic<bool> patrol_requested_{ false };

#ifdef PRISM_RUNTIME_METRICS
		static void RecordForegroundFastPathSubmit() noexcept;
#endif

		static inline thread_local CpuThreadPool* current_scheduler_ = nullptr;
		static inline thread_local std::size_t inline_remaining_ = 0;
		static inline thread_local std::size_t current_worker_index_ = 0;
	};
}

#endif
