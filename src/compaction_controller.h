#ifndef PRISM_COMPACTION_CONTROLLER_H
#define PRISM_COMPACTION_CONTROLLER_H

#include "task_scope.h"

namespace prism
{
	class DBImpl;

	class CompactionController
	{
	public:
		explicit CompactionController(DBImpl& db)
		    : db_(&db)
		{
		}
		~CompactionController() = default;

		CompactionController(const CompactionController&) = delete;
		CompactionController& operator=(const CompactionController&) = delete;
		CompactionController(CompactionController&&) = delete;
		CompactionController& operator=(CompactionController&&) = delete;

		void ScheduleIfNeeded();
		bool HasInFlightWork() const;
		void RequestStop() noexcept { stop_source_.RequestStop(); }
		bool StopRequested() const noexcept { return stop_source_.StopRequested(); }
		StopToken GetStopToken() const { return stop_source_.Token(); }

	private:
		enum class Lane
		{
			Shared,
			Flush,
			Merge
		};
		void SubmitLocked(Lane lane);

		DBImpl* db_;
		StopSource stop_source_;
		// Under the DB mutex. Shared uses the merge executor. A queued
		// install retains its DB job slot after the builder returns.
		bool merge_active_ = false;
		bool flush_active_ = false;
	};
} // namespace prism

#endif // PRISM_COMPACTION_CONTROLLER_H
