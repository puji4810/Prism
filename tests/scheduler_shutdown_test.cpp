#include "scheduler.h"

#include <atomic>
#include <gtest/gtest.h>
#include <memory>
#include <vector>

using namespace prism;

// ---------------------------------------------------------------------------
// ImmediateTasks
// Submit a large batch of immediate tasks, then let the scheduler go out of
// scope (triggering destruction/drain).  All tasks must have executed.
// ---------------------------------------------------------------------------
TEST(SchedulerShutdownTest, ImmediateTasks)
{
	auto counter = std::make_shared<std::atomic<int>>(0);
	constexpr int kNumTasks = 1000;

	{
		CpuThreadPool scheduler(4);
		for (int i = 0; i < kNumTasks; ++i)
		{
			scheduler.Submit([counter]() { counter->fetch_add(1, std::memory_order_relaxed); });
		}
		// Destructor drains all queues before returning.
	}

	EXPECT_EQ(counter->load(), kNumTasks) << "Immediate tasks were dropped on scheduler shutdown";
}

// ---------------------------------------------------------------------------
// Continuations queued from outside the pool must drain on shutdown.
// ---------------------------------------------------------------------------
TEST(SchedulerShutdownTest, ContinuationsDrainedOnShutdown)
{
	auto counter = std::make_shared<std::atomic<int>>(0);
	constexpr int kNumTasks = 1000;

	{
		CpuThreadPool scheduler(4);
		for (int i = 0; i < kNumTasks; ++i)
		{
			scheduler.SubmitContinuation({ }, [counter]() { counter->fetch_add(1, std::memory_order_relaxed); });
		}
	}

	EXPECT_EQ(counter->load(), kNumTasks) << "Continuations were dropped on scheduler shutdown";
}

// ---------------------------------------------------------------------------
// HighBacklogImmediate
// Flood the scheduler with more tasks than workers can service instantly to
// ensure the worker backlog is fully drained on shutdown.
// ---------------------------------------------------------------------------
TEST(SchedulerShutdownTest, HighBacklogImmediate)
{
	auto counter = std::make_shared<std::atomic<int>>(0);
	constexpr int kNumTasks = 5000;

	{
		// Use 2 threads to maximise backlog pressure.
		CpuThreadPool scheduler(2);
		for (int i = 0; i < kNumTasks; ++i)
		{
			scheduler.Submit([counter]() { counter->fetch_add(1, std::memory_order_relaxed); });
		}
	}

	EXPECT_EQ(counter->load(), kNumTasks) << "High-backlog immediate tasks were dropped on scheduler shutdown";
}

// ---------------------------------------------------------------------------
// LateSubmissionsDuringShutdown
// Jobs already running in the pool can submit children during shutdown.
// ---------------------------------------------------------------------------
TEST(SchedulerShutdownTest, LateSubmissionsDuringShutdown)
{
	auto outer_counter = std::make_shared<std::atomic<int>>(0);
	auto inner_counter = std::make_shared<std::atomic<int>>(0);
	constexpr int kOuter = 100;

	{
		CpuThreadPool scheduler(4);
		for (int i = 0; i < kOuter; ++i)
		{
			scheduler.Submit([&scheduler, outer_counter, inner_counter]() {
				outer_counter->fetch_add(1, std::memory_order_relaxed);
				// Submit a child task from within a worker — this is a "late"
				// submission that must also be drained.
				scheduler.Submit([inner_counter]() { inner_counter->fetch_add(1, std::memory_order_relaxed); });
			});
		}
	}

	EXPECT_EQ(outer_counter->load(), kOuter) << "Outer tasks were dropped";
	EXPECT_EQ(inner_counter->load(), kOuter) << "Inner (late-submitted) tasks were dropped on shutdown";
}

// ---------------------------------------------------------------------------
// Immediate jobs can submit affinity work and continuations during drain.
// Check each job separately so duplicates cannot hide a dropped job.
// ---------------------------------------------------------------------------
TEST(SchedulerShutdownTest, AllSubmissionPathsDrainedExactlyOnce)
{
	constexpr int kJobs = 500;
	std::vector<std::atomic<int>> visits(kJobs * 5);
	{
		CpuThreadPool scheduler(2);
		for (int i = 0; i < kJobs; ++i)
		{
			scheduler.Submit([&, i] {
				++visits[5 * i];
				scheduler.Submit([&, i] { ++visits[5 * i + 3]; });
				scheduler.SubmitParallel([&, i] { ++visits[5 * i + 4]; });
				auto ctx = scheduler.CaptureContext();
				ASSERT_TRUE(ctx.IsValid());
				scheduler.SubmitIn(ctx, [&, i, ctx] {
					++visits[5 * i + 1];
					scheduler.SubmitContinuation(ctx, [&, i] { ++visits[5 * i + 2]; });
				});
			});
		}
	}
	for (const auto& visit : visits)
		EXPECT_EQ(visit.load(), 1);
}

// ---------------------------------------------------------------------------
// WorkerLocalReentrantSubmitDuringShutdownDrain
// Worker threads that submit new jobs during shutdown drain must still have
// those late-submitted jobs drained. This is the re-entrant submit invariant:
// draining jobs may spawn more work, and the system must not drop it.
// ---------------------------------------------------------------------------
TEST(SchedulerShutdownTest, WorkerLocalReentrantSubmitDuringShutdownDrain)
{
	auto outer_counter = std::make_shared<std::atomic<int>>(0);
	auto inner_counter = std::make_shared<std::atomic<int>>(0);
	constexpr int kOuter = 200;

	{
		CpuThreadPool scheduler(4);
		for (int i = 0; i < kOuter; ++i)
		{
			scheduler.Submit([&scheduler, outer_counter, inner_counter]() {
				outer_counter->fetch_add(1, std::memory_order_relaxed);
				// Re-entrant submit: worker submits a child job during its own execution.
				// During shutdown drain, this child must also be drained.
				scheduler.Submit([inner_counter]() { inner_counter->fetch_add(1, std::memory_order_relaxed); });
			});
		}
	}

	EXPECT_EQ(outer_counter->load(), kOuter) << "Outer tasks were dropped";
	EXPECT_EQ(inner_counter->load(), kOuter) << "Inner re-entrant tasks were dropped during shutdown drain";
}
