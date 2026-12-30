#ifndef PRISM_CONTINUATION_H
#define PRISM_CONTINUATION_H

#include "scheduler.h"

#include <atomic>
#include <cassert>
#include <coroutine>
#include <type_traits>
#include <utility>

namespace prism
{
	// Non-owning. A bound executor must accept submissions until the awaiting
	// coroutine resumes. CpuThreadPool also supports inline execution and affinity.
	class ResumeTarget
	{
	public:
		ResumeTarget() = default;
		ResumeTarget(CpuThreadPool& pool) noexcept
		    : pool_(&pool)
		{
		}
		ResumeTarget(ExecutorRef executor) noexcept
		    : custom_(executor)
		{
			assert(executor.submit);
		}

		template <typename Executor>
		    requires(!std::is_same_v<Executor, ResumeTarget> && requires(Executor& e, InlineJob job) { e.Submit(std::move(job)); })
		ResumeTarget(Executor& executor) noexcept
		    : custom_(executor)
		{
		}

	private:
		friend class Continuation;
		CpuThreadPool* pool_ = nullptr;
		ExecutorRef custom_;
	};

	// The awaiter owns this one-shot handshake until await_resume. Publish pairs
	// with TrySuspend so exactly one side chooses how to continue. A submit or
	// resume may destroy the frame immediately. Never access it afterwards.
	class Continuation
	{
	public:
		Continuation() = default;
		explicit Continuation(ResumeTarget target) noexcept
		    : target_(target)
		{
		}

		void Bind(ResumeTarget target) noexcept { target_ = target; }

		void Start(std::coroutine_handle<> handle, CpuThreadPool* fallback = nullptr, bool allow_caller_inline = false) noexcept
		{
			handle_ = handle;
			if (target_.custom_.submit)
				return;
			if (!target_.pool_)
			{
				target_.pool_ = CpuThreadPool::Current();
				if (!target_.pool_)
				{
					target_.pool_ = fallback;
					caller_inline_ = allow_caller_inline;
				}
			}
			if (target_.pool_)
				context_ = target_.pool_->CaptureContext();
		}

		// Call last in await_suspend. Early completion still honors explicit
		// bindings and the worker's budget, even when the work ran synchronously.
		bool TrySuspend()
		{
			auto expected = Phase::kStarting;
			if (phase_.compare_exchange_strong(expected, Phase::kSuspended, std::memory_order_acq_rel))
				return true;

			assert(expected == Phase::kCompleted);
			if (caller_inline_ || CanInline())
				return false;
			Post();
			return true;
		}

		// A write group publishes every result before dispatching any waiter.
		[[nodiscard]] bool Publish() noexcept
		{
			const auto previous = phase_.exchange(Phase::kCompleted, std::memory_order_acq_rel);
			assert(previous != Phase::kCompleted);
			return previous == Phase::kSuspended;
		}

		void Dispatch(bool grouped = false) const
		{
			// Renewing an idle worker's budget is safe for an await loop. A
			// recursive resume also consumes stack, even with an empty queue.
			if ((target_.pool_ && resume_depth_ >= CpuThreadPool::kInlineBudget) || !CanInline())
				return Post(grouped);

			struct ResumeScope
			{
				ResumeScope() { ++resume_depth_; }
				~ResumeScope() { --resume_depth_; }
			} scope;
			handle_.resume();
		}

		void Complete()
		{
			if (Publish())
				Dispatch();
		}

	private:
		bool CanInline() const noexcept
		{
			if (target_.pool_)
				return target_.pool_->TryConsumeInlineBudget();
			// Standalone AsyncOp without a runtime or a caller pool.
			return !target_.custom_.submit;
		}

		void Post(bool grouped = false) const
		{
			auto resume = [handle = handle_] { handle.resume(); };
			if (target_.custom_.submit)
				target_.custom_.Submit(resume);
			else if (grouped && context_.IsValid())
				// A burst already fans out to its captured workers. Repeatedly
				// probing peers here migrates subsequent writes between workers.
				target_.pool_->SubmitIn(context_, resume);
			else
				target_.pool_->SubmitContinuation(context_, resume);
		}

		static inline thread_local std::size_t resume_depth_ = 0;
		enum class Phase
		{
			kStarting,
			kSuspended,
			kCompleted
		};
		ResumeTarget target_;
		CpuThreadPool::Context context_;
		std::coroutine_handle<> handle_;
		std::atomic<Phase> phase_{ Phase::kStarting };
		bool caller_inline_ = false;
	};
}

#endif
