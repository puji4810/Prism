#ifndef PRISM_WRITE_COORDINATOR_H
#define PRISM_WRITE_COORDINATOR_H

#include "async_write_op.h"
#include "db_impl.h"
#include "scheduler.h"

#include <cstddef>
#include <deque>
#include <mutex>
#include <vector>

namespace prism
{
	class DBImpl;
	class SerialExecutor;

	class WriteCoordinator
	{
	public:
		WriteCoordinator(DBImpl& db, SerialExecutor& executor);

		Status SubmitSync(WriteOptions options, WriteBatch batch);
		AsyncWriteOp SubmitAsync(WriteOptions options, WriteBatch batch);
		void StopAdmission();

	private:
		friend struct AsyncWriteOp::Awaiter;
		friend class DBImpl;
		friend struct WriteGroupTestAccess;

		void Enqueue(WriteRequestState* request);
		void Drain();
		void PlanGroup(std::vector<WriteRequestState*> group, DBImpl::WriteAttempt attempt);
		void StartGroup(std::vector<WriteRequestState*> group, Status status, DBImpl::WritePlan&& plan);
		static void PublishGroup(std::vector<WriteRequestState*>& group, const Status& status);
		static void ResumeGroup(const std::vector<WriteRequestState*>& group);
		bool FinishGroup();
		void FillGroupLocked(std::vector<WriteRequestState*>& group, std::size_t bytes, std::size_t limit);
		void RefillAfterSlowdown(std::vector<WriteRequestState*>& group);

		static constexpr std::size_t kMaxGroupRequests = 128;
		static constexpr std::size_t kMaxGroupBytes = 1 * 1024 * 1024;
		// Keep the original grouping under light load. Count the delayed
		// group and the FIFO together, independent of the number of clients.
		static constexpr std::size_t kMinSlowdownBacklog = 16;
		// Limit the whole refilled group so one L0 delay cannot release a large burst.
		static constexpr std::size_t kSlowdownGroupBytes = 4 * 1024;
		static_assert(kSlowdownGroupBytes <= kMaxGroupBytes);

		DBImpl& db_;
		SerialExecutor& executor_;
		std::mutex mutex_;
		// One guard follows a drain from initial submission through WAL I/O
		// and publication. It is released before running client continuations.
		DBImpl::Operations::Guard drain_;
		std::deque<WriteRequestState*> queue_;
		std::size_t queued_bytes_ = 0;
		bool group_in_flight_ = false;
	};
} // namespace prism

#endif // PRISM_WRITE_COORDINATOR_H
