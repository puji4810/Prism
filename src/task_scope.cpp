#include "task_scope.h"

namespace prism
{
	struct StopSource::StopState
	{
		std::atomic<bool> stop_requested{ false };
	};

	struct StopToken::ChainNode
	{
		std::shared_ptr<StopSource::StopState> state;
		std::shared_ptr<const ChainNode> parent;
	};

	StopSource::StopSource()
	    : state_(std::make_shared<StopState>())
	{
	}

	void StopSource::RequestStop() noexcept { state_->stop_requested.store(true, std::memory_order_release); }

	bool StopSource::StopRequested() const noexcept { return state_->stop_requested.load(std::memory_order_acquire); }

	StopToken StopSource::Token() const { return Token(StopToken{ }); }

	StopToken StopSource::Token(StopToken parent) const
	{
		auto chain = std::make_shared<StopToken::ChainNode>();
		chain->state = state_;
		chain->parent = std::move(parent.chain_);
		return StopToken(std::move(chain));
	}

	bool StopToken::StopRequested() const noexcept
	{
		// chain_ owns the entire immutable parent chain for the duration of this
		// call, so traversal does not need a shared_ptr ref/unref at every node.
		const ChainNode* current = chain_.get();
		while (current)
		{
			if (current->state && current->state->stop_requested.load(std::memory_order_acquire))
			{
				return true;
			}
			current = current->parent.get();
		}
		return false;
	}

	bool StopToken::CheckStop() const noexcept
	{
		const bool stop_requested = StopRequested();
		if (stop_requested)
		{
#ifdef PRISM_RUNTIME_METRICS
			RuntimeMetrics::Instance().cooperative_checkpoint_cancel.fetch_add(1, std::memory_order_relaxed);
#endif
		}
		return stop_requested;
	}

	void Quarantine::StoreCancelled()
	{
		std::lock_guard lock(mutex_);
		entries_.push_back(Entry{ EntryKind::kCancelled, std::any{ } });
	}

	void Quarantine::StoreUnit()
	{
		std::lock_guard lock(mutex_);
		entries_.push_back(Entry{ EntryKind::kUnit, std::any{ } });
	}

	void Quarantine::StoreException(std::exception_ptr exception)
	{
		std::lock_guard lock(mutex_);
		entries_.push_back(Entry{ EntryKind::kException, std::any(std::move(exception)) });
	}

	std::size_t Quarantine::Size() const
	{
		std::lock_guard lock(mutex_);
		return entries_.size();
	}

	std::size_t Quarantine::Count(EntryKind kind) const
	{
		std::lock_guard lock(mutex_);
		std::size_t count = 0;
		for (const auto& entry : entries_)
		{
			if (entry.kind == kind)
			{
				++count;
			}
		}
		return count;
	}

	std::vector<Quarantine::Entry> Quarantine::Snapshot() const
	{
		std::lock_guard lock(mutex_);
		return entries_;
	}

	TaskScope::TaskScope(ExecutorRef executor)
	    : TaskScope(executor, StopToken{ })
	{
	}

	TaskScope::TaskScope(ExecutorRef executor, StopToken parent_token)
	    : executor_(executor)
	    , token_(stop_source_.Token(std::move(parent_token)))
	    , quarantine_(std::make_shared<Quarantine>())
	{
	}

	TaskScope::~TaskScope()
	{
		RequestStop();
		Join();
	}

	void TaskScope::RequestStop() noexcept { stop_source_.RequestStop(); }

	bool TaskScope::StopRequested() const noexcept { return token_.StopRequested(); }

	StopToken TaskScope::GetStopToken() const { return token_; }

	void TaskScope::Join()
	{
		if (auto* pool = CpuThreadPool::Current(); pool && executor_.As<CpuThreadPool>() == pool && InFlight() != 0)
			pool->HelpChildren(children_);

		std::unique_lock lock(children_.mutex);
		join_cv_.wait(lock, [this] { return in_flight_.load(std::memory_order_acquire) == 0; });
	}

	std::size_t TaskScope::InFlight() const noexcept { return in_flight_.load(std::memory_order_acquire); }

	Quarantine& TaskScope::QuarantineSink() noexcept { return *quarantine_; }

	const Quarantine& TaskScope::QuarantineSink() const noexcept { return *quarantine_; }

	bool TaskScope::JoinAwaiter::await_ready() const noexcept
	{
		if (scope_.InFlight() != 0)
			return false;
		auto* pool = CpuThreadPool::Current();
		return !pool || pool->TryConsumeInlineBudget();
	}

	void TaskScope::JoinAwaiter::await_suspend(std::coroutine_handle<> handle)
	{
		auto* pool = CpuThreadPool::Current();
		if (!pool)
			pool = scope_.resume_pool_;
		pending_ = std::make_shared<std::coroutine_handle<>>(handle);
		JoinWaiter waiter{ pending_, pool, pool ? pool->CaptureContext() : CpuThreadPool::Context{ }, scope_.executor_ };
		{
			std::lock_guard lock(scope_.children_.mutex);
			if (scope_.InFlight() != 0)
			{
				scope_.waiters_.push_back(waiter);
				return;
			}
		}
		// Completion raced registration, or a ready join exhausted its budget.
		// Posting may immediately resume and destroy this frame.
		waiter.Post();
	}

	void TaskScope::JoinWaiter::Post() const
	{
		if (pending.expired())
			return;
		auto resume = [weak = pending] {
			if (auto handle = weak.lock())
				handle->resume();
		};
		if (pool)
			pool->SubmitContinuation(context, std::move(resume));
		else
			executor.Submit(std::move(resume));
	}

	void TaskScope::SubmitChild(InlineJob job)
	{
		in_flight_.fetch_add(1, std::memory_order_acq_rel);
		try
		{
			if (auto* pool = executor_.As<CpuThreadPool>())
				pool->SubmitJob(detail::ScopedJob{ children_, std::move(job) });
			else
				executor_.Submit(std::move(job));
		}
		catch (...)
		{
			// A rejected submission has no child to publish completion.
			FinishChild();
			throw;
		}
	}

	void TaskScope::FinishChild() noexcept
	{
		std::vector<JoinWaiter> ready;
		{
			std::lock_guard lock(children_.mutex);
			if (in_flight_.fetch_sub(1, std::memory_order_acq_rel) != 1)
				return;
			ready.swap(waiters_);
			join_cv_.notify_all();
		}
		// A synchronous joiner or the first resumed coroutine can destroy
		// the scope now. Dispatch only from the detached batch.
		for (const auto& waiter : ready)
			waiter.Post();
	}

} // namespace prism
