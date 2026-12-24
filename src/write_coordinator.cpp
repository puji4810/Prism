#include "write_coordinator.h"

#include "async_runtime.h"
#include "db_impl.h"
#include "runtime_metrics.h"
#include "write_batch_internal.h"

#include <cassert>
#include <cstdlib>
#include <memory>
#include <utility>

namespace prism
{
	WriteRequestState::WriteRequestState(WriteOptions write_options, WriteBatch write_batch, BlockingWait* blocking_wait_arg)
	    : options(write_options)
	    , batch(std::move(write_batch))
	    , blocking_wait(blocking_wait_arg)
	{
	}

	void WriteRequestState::WaitBlocking()
	{
		assert(blocking_wait != nullptr);
		std::unique_lock lock(blocking_wait->mutex);
		blocking_wait->cv.wait(lock, [this] { return blocking_wait->done; });
	}

	bool WriteRequestState::Publish(Status completion_status)
	{
		status = std::move(completion_status);
		if (blocking_wait != nullptr)
		{
			// The waiter owns both the request and its CV on its stack.
			std::lock_guard lock(blocking_wait->mutex);
			blocking_wait->done = true;
			blocking_wait->cv.notify_one();
			return false;
		}

		return continuation.Publish();
	}

	AsyncWriteOp::AsyncWriteOp(WriteCoordinator& coordinator, WriteOptions options, WriteBatch batch)
	    : coordinator_(&coordinator)
	    , state_(std::make_unique<WriteRequestState>(options, std::move(batch)))
	{
	}

	AsyncWriteOp::AsyncWriteOp(
	    WriteCoordinator& coordinator, void* keep_alive, void (*release_keep_alive)(void*), WriteOptions options, WriteBatch batch)
	    : coordinator_(&coordinator)
	    , state_(std::make_unique<WriteRequestState>(options, std::move(batch)))
	    , keep_alive_(keep_alive)
	    , release_keep_alive_(release_keep_alive)
	{
	}

	AsyncWriteOp::~AsyncWriteOp()
	{
		if (keep_alive_ != nullptr)
		{
			release_keep_alive_(keep_alive_);
		}
	}

	AsyncWriteOp::AsyncWriteOp(AsyncWriteOp&& other) noexcept
	    : coordinator_(std::exchange(other.coordinator_, nullptr))
	    , state_(std::move(other.state_))
	    , keep_alive_(std::exchange(other.keep_alive_, nullptr))
	    , release_keep_alive_(std::exchange(other.release_keep_alive_, nullptr))
	{
	}

	AsyncWriteOp& AsyncWriteOp::operator=(AsyncWriteOp&& other) noexcept
	{
		if (this != &other)
		{
			if (keep_alive_ != nullptr)
			{
				release_keep_alive_(keep_alive_);
			}
			coordinator_ = std::exchange(other.coordinator_, nullptr);
			state_ = std::move(other.state_);
			keep_alive_ = std::exchange(other.keep_alive_, nullptr);
			release_keep_alive_ = std::exchange(other.release_keep_alive_, nullptr);
		}
		return *this;
	}

	AsyncWriteOp::Awaiter AsyncWriteOp::operator co_await() && noexcept
	{
		return Awaiter{
			coordinator_,
			std::move(state_),
			std::exchange(keep_alive_, nullptr),
			std::exchange(release_keep_alive_, nullptr),
		};
	}

	bool AsyncWriteOp::Awaiter::await_ready() const noexcept { return false; }

	bool AsyncWriteOp::Awaiter::await_suspend(std::coroutine_handle<> handle)
	{
		state->continuation.Start(handle, coordinator->executor_.DefaultResumePool());
		coordinator->Enqueue(state.get());
		return state->continuation.TrySuspend();
	}

	Status AsyncWriteOp::Awaiter::await_resume() { return std::move(state->status); }

	AsyncWriteOp::Awaiter::~Awaiter()
	{
		if (keep_alive != nullptr)
		{
			release_keep_alive(keep_alive);
		}
	}

	WriteCoordinator::WriteCoordinator(DBImpl& db, SerialExecutor& executor)
	    : db_(db)
	    , executor_(executor)
	{
	}

	Status WriteCoordinator::SubmitSync(WriteOptions options, WriteBatch batch)
	{
		if (executor_.IsCurrentWorker())
		{
			std::terminate();
		}

		WriteRequestState::BlockingWait blocking_wait;
		WriteRequestState state(options, std::move(batch), &blocking_wait);
		Enqueue(&state);
		state.WaitBlocking();
		return std::move(state.status);
	}

	AsyncWriteOp WriteCoordinator::SubmitAsync(WriteOptions options, WriteBatch batch)
	{
		return AsyncWriteOp(*this, options, std::move(batch));
	}

	void WriteCoordinator::Enqueue(WriteRequestState* request)
	{
		bool should_schedule = false;
		Status rejection;
		const auto bytes = request->batch.ApproximateSize();
		const auto byte_limit = db_.options_.max_queued_write_bytes;
		{
			std::lock_guard lock(mutex_);
			if (db_.shutting_down_.load(std::memory_order_acquire))
			{
				rejection = Status::Shutdown();
			}
			else if (drain_
			    && (queue_.size() >= db_.options_.max_queued_writes || bytes > byte_limit || queued_bytes_ > byte_limit - bytes))
			{
				rejection = Status::Busy("write queue full");
			}
			else
			{
				queue_.push_back(request);
				queued_bytes_ += bytes;
				if (!drain_)
				{
					drain_ = db_.operations_.TryEnter(DBImpl::kWriteSlot);
					assert(drain_);
					should_schedule = true;
				}
			}
		}

		if (!rejection.ok())
		{
			request->Publish(std::move(rejection)); // Still submitting or blocking.
			return;
		}
		if (should_schedule)
		{
			executor_.Submit([this] { Drain(); });
		}
	}

	void WriteCoordinator::FillGroupLocked(std::vector<WriteRequestState*>& group, std::size_t bytes, std::size_t limit)
	{
		assert(!queue_.empty());
		const bool sync = (group.empty() ? queue_.front() : group.front())->options.sync;
		// TODO(write-group-policy): Consider allowing sync=false requests immediately
		// behind a sync=true group to piggyback on the same fsync. This requires clearly
		// documenting durability semantics and proving that it does not reorder visible
		// sequence publication.
		while (!queue_.empty() && group.size() < kMaxGroupRequests)
		{
			WriteRequestState* request = queue_.front();
			if (request->options.sync != sync)
			{
				break;
			}

			const std::size_t request_bytes = request->batch.ApproximateSize();
			if (!group.empty() && (bytes >= limit || request_bytes > limit - bytes))
			{
				break;
			}

			bytes += request_bytes;
			group.push_back(request);
			queue_.pop_front();
			queued_bytes_ -= request_bytes;
		}
	}

	void WriteCoordinator::RefillAfterSlowdown(std::vector<WriteRequestState*>& group)
	{
		// The timer owns an unreserved group. Only this retry may extend it.
		assert(!group.empty());
		if (group.size() >= kMaxGroupRequests)
			return;
		std::size_t bytes = 0;
		for (const auto* request : group)
		{
			bytes += request->batch.ApproximateSize();
			if (bytes >= kSlowdownGroupBytes)
				return;
		}

		std::lock_guard lock(mutex_);
		assert(group_in_flight_ && drain_);
		if (queue_.empty() || group.size() + queue_.size() < kMinSlowdownBacklog || db_.shutting_down_.load(std::memory_order_acquire))
			return;
#ifdef PRISM_RUNTIME_METRICS
		const auto before = group.size();
		const auto queued = queued_bytes_;
#endif
		FillGroupLocked(group, bytes, kSlowdownGroupBytes);
#ifdef PRISM_RUNTIME_METRICS
		if (group.size() > before)
		{
			auto& metrics = RuntimeMetrics::Instance();
			metrics.write_refill_count.fetch_add(1, std::memory_order_relaxed);
			metrics.write_refill_requests.fetch_add(group.size() - before, std::memory_order_relaxed);
			metrics.write_refill_bytes.fetch_add(queued - queued_bytes_, std::memory_order_relaxed);
		}
#endif
	}

	void WriteCoordinator::Drain()
	{
		std::vector<WriteRequestState*> group;
		DBImpl::Operations::Guard finished;
		{
			std::lock_guard lock(mutex_);
			assert(drain_ && !group_in_flight_);
			if (queue_.empty() || db_.shutting_down_.load(std::memory_order_acquire))
			{
				finished = std::move(drain_);
				return;
			}
			FillGroupLocked(group, 0, kMaxGroupBytes);
			group_in_flight_ = true;
		}

		PlanGroup(std::move(group), DBImpl::WriteAttempt::Initial);
	}

	void WriteCoordinator::PlanGroup(std::vector<WriteRequestState*> group, DBImpl::WriteAttempt attempt)
	{
		WriteBatch merged;
		DBImpl::WritePlan plan;
		auto result = db_.PlanWriteGroupForCoordinator(group, &merged, &plan, attempt);
		if (!result)
			return;
		if (attempt == DBImpl::WriteAttempt::Rotate)
		{
			// Return the reservation to the serial lane. Even an immediately
			// completed append must wait for StartGroup to release its plan.
			executor_.Submit([this, group = std::move(group), status = std::move(*result), plan = std::move(plan)]() mutable {
				StartGroup(std::move(group), std::move(status), std::move(plan));
			});
			return;
		}
		StartGroup(std::move(group), std::move(*result), std::move(plan));
	}

	void WriteCoordinator::StartGroup(std::vector<WriteRequestState*> group, Status s, DBImpl::WritePlan&& plan)
	{
#ifdef PRISM_RUNTIME_METRICS
		RuntimeMetrics::Instance().write_groups_completed.fetch_add(1, std::memory_order_relaxed);
		RuntimeMetrics::Instance().write_group_requests_total.fetch_add(group.size(), std::memory_order_relaxed);
		RuntimeMetrics::Instance().write_group_bytes_total.fetch_add(plan.commit_batch.ApproximateSize(), std::memory_order_relaxed);
#endif
		if (!s.ok() || plan.visible_sequence == 0)
		{
			// Keep synchronous planning failures ordered behind the group whose
			// completion is currently being published. This also lets Drain() be
			// called below to start the next WAL before completing the prior group
			// without allowing a later failed group to complete first.
			executor_.Submit([this, group = std::move(group), status = std::move(s)]() mutable {
				PublishGroup(group, status);
				const bool should_continue = FinishGroup();
				ResumeGroup(group);
				if (should_continue)
				{
					Drain();
				}
			});
			return;
		}

		auto plan_state = std::make_shared<DBImpl::WritePlan>(std::move(plan));
		db_.StartWritePlanForCoordinator(*plan_state, [this, group = std::move(group), plan_state](Status wal_status) mutable {
			executor_.Submit(
			    [this, group = std::move(group), plan_state = std::move(plan_state), wal_status = std::move(wal_status)]() mutable {
				    Status group_status = std::move(wal_status);
				    if (group_status.ok())
				    {
					    group_status = db_.CommitWriteGroupForCoordinator(*plan_state);
				    }
				    else
				    {
					    db_.RecordWriteFailureForCoordinator(group_status);
				    }
				    // Release the captured memtable before reporting quiescence.
				    plan_state.reset();
				    PublishGroup(group, group_status);
				    const bool should_continue = FinishGroup();
				    if (should_continue)
				    {
					    // Reserve and submit the next WAL group before resuming up to
					    // kMaxGroupRequests client coroutines. Their continuation work then
					    // overlaps the next append instead of leaving the WAL lane idle.
					    Drain();
				    }
				    ResumeGroup(group);
			    });
		});
	}

	// Publish the entire group under the drain guard. Only suspended frames
	// survive publication. A blocking waiter can already have left its stack.
	void WriteCoordinator::PublishGroup(std::vector<WriteRequestState*>& group, const Status& status)
	{
		std::erase_if(group, [&](WriteRequestState* request) { return !request->Publish(status); });
	}

	// Requires no coordinator or DB access. Resuming can drop the last handle.
	void WriteCoordinator::ResumeGroup(const std::vector<WriteRequestState*>& group)
	{
		const bool grouped = group.size() > 1;
		for (auto* request : group)
			request->continuation.Dispatch(grouped);
	}

	bool WriteCoordinator::FinishGroup()
	{
		DBImpl::Operations::Guard finished;
		{
			std::lock_guard lock(mutex_);
			group_in_flight_ = false;
			if (!queue_.empty() && !db_.shutting_down_.load(std::memory_order_acquire))
				return true;
			finished = std::move(drain_);
		}
		return false;
	}

	void WriteCoordinator::StopAdmission()
	{
		std::vector<WriteRequestState*> queued;
		{
			std::lock_guard lock(mutex_);
			assert(db_.shutting_down_.load(std::memory_order_acquire));
			queued.assign(queue_.begin(), queue_.end());
			queue_.clear();
			queued_bytes_ = 0;
			// A posted Drain still owns its guard even if the queue is empty.
		}
		if (queued.empty())
			return;
		PublishGroup(queued, Status::Shutdown());
		if (!queued.empty())
			executor_.Submit([queued = std::move(queued)] { ResumeGroup(queued); });
	}
} // namespace prism
