#include "compaction_controller.h"

#include "async_runtime.h"
#include "db_impl.h"
#include "runtime_metrics.h"

namespace prism
{
	void CompactionController::ScheduleIfNeeded()
	{
		if (db_->shutting_down_.load(std::memory_order_acquire) || stop_source_.StopRequested() || !db_->bg_error_.ok())
			return;

		const bool flush = db_->imm_ && !db_->flush_job_;
		const bool merge = !db_->merge_job_ && !db_->installing_version_ && db_->versions_->current()->compaction_score() >= 1;
		if (!db_->runtime_->FlushExecutor())
		{
			if (!merge_active_ && (flush || merge))
				SubmitLocked(Lane::Shared);
			return;
		}

		if (flush && !flush_active_)
			SubmitLocked(Lane::Flush);
		if (merge && !merge_active_)
			SubmitLocked(Lane::Merge);
	}

	void CompactionController::SubmitLocked(Lane lane)
	{
		auto& active = lane == Lane::Flush ? flush_active_ : merge_active_;
		assert(!active);
		auto guard = db_->operations_.TryEnter(DBImpl::kBackgroundSlot);
		assert(guard);
		active = true;
#ifdef PRISM_RUNTIME_METRICS
		RuntimeMetrics::Instance().compaction_jobs_submitted.fetch_add(1, std::memory_order_relaxed);
#endif
		auto& executor = lane == Lane::Flush ? *db_->runtime_->FlushExecutor() : db_->runtime_->CompactionExecutor();
		executor.Submit([this, lane, guard = std::move(guard)]() mutable {
			std::unique_lock lock(db_->mutex_);
#ifdef PRISM_RUNTIME_METRICS
			auto& metrics = RuntimeMetrics::Instance();
			metrics.active_compaction_lane.fetch_add(1, std::memory_order_relaxed);
#endif
			++db_->background_compaction_start_count_;
			auto token = GetStopToken();
			while (db_->hold_background_compaction_ && !db_->shutting_down_.load(std::memory_order_acquire) && !token.StopRequested())
				db_->background_work_finished_signal_.wait(lock);

			// The shared lane chooses at execution time so a new immutable
			// table can preempt a merge that is still in the executor queue.
			const bool flush = lane == Lane::Flush || (lane == Lane::Shared && db_->imm_);
			db_->BackgroundCompaction(token, flush, guard);

			(lane == Lane::Flush ? flush_active_ : merge_active_) = false;
#ifdef PRISM_RUNTIME_METRICS
			metrics.active_compaction_lane.fetch_sub(1, std::memory_order_relaxed);
			metrics.compaction_jobs_completed.fetch_add(1, std::memory_order_relaxed);
#endif
			db_->background_compaction_finish_count_.fetch_add(1, std::memory_order_release);
			// A ready job handed its guard to the current installer. Its
			// builder returning does not free the immutable or relieve L0.
			if (guard)
				db_->NotifyBackgroundProgressLocked();
			ScheduleIfNeeded();
			lock.unlock();
			guard.Reset();
		});
	}

	bool CompactionController::HasInFlightWork() const { return merge_active_ || flush_active_ || db_->flush_job_ || db_->merge_job_; }
} // namespace prism
