#include "scheduler.h"

#include <atomic>
#include <chrono>
#include <future>
#include <latch>
#include <gtest/gtest.h>
#include <semaphore>
#include <stdexcept>

using namespace prism;
using namespace std::chrono_literals;

// ---------------------------------------------------------------------------
// WorkerLoopThrowTerminates
// A job submitted via Submit() executes on a worker thread. Any exception
// escaping the job must trigger std::terminate() (fail-fast contract).
// ---------------------------------------------------------------------------
TEST(SchedulerExceptionsTest, WorkerLoopThrowTerminates)
{
	ASSERT_DEATH(
	    {
		    CpuThreadPool scheduler(2);
		    std::binary_semaphore job_started{ 0 };

		    scheduler.Submit([&job_started]() {
			    job_started.release();
			    throw std::runtime_error("contract violation");
		    });

		    // Wait until the throw is actually in-flight before the process dies.
		    job_started.acquire();
		    // Brief yield to let the exception propagate into the catch handler.
		    std::this_thread::yield();
	    },
	    "");
}

// ---------------------------------------------------------------------------
// AffinityJobThrowTerminates
// A job submitted via SubmitIn() (worker-affinity path) also executes on a
// worker thread through the same Consume() loop. Exceptions must terminate.
// ---------------------------------------------------------------------------
TEST(SchedulerExceptionsTest, AffinityJobThrowTerminates)
{
	ASSERT_DEATH(
	    {
		    CpuThreadPool scheduler(2);
		    std::binary_semaphore affinity_submitted{ 0 };

		    // Submit a job that captures its own context and re-submits a
		    // throwing job back to itself via affinity.
		    scheduler.Submit([&scheduler, &affinity_submitted]() {
			    auto ctx = scheduler.CaptureContext();
			    scheduler.SubmitIn(ctx, []() { throw std::logic_error("affinity contract violation"); });
			    affinity_submitted.release();
		    });

		    affinity_submitted.acquire();
		    // The throwing affinity job is now queued; give it time to run.
		    std::this_thread::yield();
	    },
	    "");
}

// ---------------------------------------------------------------------------
// An immediate job queued behind occupied workers must still terminate
// the process if it throws while the pool is shutting down.
// ---------------------------------------------------------------------------
TEST(SchedulerExceptionsTest, QueuedJobThrowDuringShutdownTerminates)
{
	ASSERT_DEATH(
	    {
		    // Occupy both workers before queuing the throwing job.
		    constexpr int kWorkers = 2;
		    std::atomic<int> blockers_entered{ 0 };
		    std::atomic<bool> exit_requested{ false };
		    CpuThreadPool scheduler(kWorkers);

		    for (int i = 0; i < kWorkers; ++i)
		    {
			    scheduler.Submit([&blockers_entered, &exit_requested]() {
				    blockers_entered.fetch_add(1, std::memory_order_relaxed);
				    // Spin until exit is signalled so we don't hold a semaphore.
				    while (!exit_requested.load(std::memory_order_acquire))
					    std::this_thread::yield();
			    });
		    }

		    // Wait until all workers are executing the blocking jobs.
		    while (blockers_entered.load(std::memory_order_acquire) < kWorkers)
			    std::this_thread::yield();

		    scheduler.Submit([]() { throw std::runtime_error("queued job contract violation"); });
		    exit_requested.store(true, std::memory_order_release);
	    },
	    "");
}

// ---------------------------------------------------------------------------
// Occupy both workers and publish the first worker's context only on exit.
// The second worker then queues a job onto the stopped worker. Only the
// destroying thread can run it in the final drain.
// ---------------------------------------------------------------------------
TEST(SchedulerExceptionsTest, DrainRemainingThrowTerminates)
{
	ASSERT_DEATH(
	    {
		    const auto destroying_thread = std::this_thread::get_id();
		    std::promise<CpuThreadPool::Context> departed;
		    auto context = departed.get_future();
		    std::latch running(2);
		    CpuThreadPool scheduler(2);
		    scheduler.Submit([&] {
			    departed.set_value_at_thread_exit(scheduler.CaptureContext());
			    running.arrive_and_wait();
		    });
		    scheduler.Submit([&] {
			    running.arrive_and_wait();
			    scheduler.SubmitIn(context.get(), [destroying_thread] {
				    if (std::this_thread::get_id() == destroying_thread)
					    throw std::runtime_error("drain remaining contract violation");
			    });
		    });
		    running.wait();
	    },
	    "");
}

// ---------------------------------------------------------------------------
// CaughtExceptionDoesNotAffectScheduler
// A task that internally catches its own exception must not affect the
// scheduler's ability to process subsequent tasks. The worker and scheduler
// must remain healthy.
// ---------------------------------------------------------------------------
TEST(SchedulerExceptionsTest, CaughtExceptionDoesNotAffectScheduler)
{
	CpuThreadPool scheduler(2);

	std::atomic<int> before_counter{ 0 };
	std::atomic<int> after_counter{ 0 };

	// Submit a task that throws and catches internally.
	scheduler.Submit([&before_counter]() {
		try
		{
			throw std::runtime_error("handled inside task");
		}
		catch (...)
		{
		}
		before_counter.fetch_add(1, std::memory_order_release);
	});

	// Wait for it to complete, then submit more work.
	auto start = std::chrono::steady_clock::now();
	while (before_counter.load(std::memory_order_acquire) == 0 && std::chrono::steady_clock::now() - start < 5s)
		std::this_thread::yield();

	ASSERT_EQ(before_counter.load(), 1) << "Task that caught its own exception did not complete";

	for (int i = 0; i < 50; ++i)
	{
		scheduler.Submit([&after_counter]() { after_counter.fetch_add(1, std::memory_order_relaxed); });
	}

	start = std::chrono::steady_clock::now();
	while (after_counter.load(std::memory_order_acquire) < 50 && std::chrono::steady_clock::now() - start < 5s)
		std::this_thread::yield();

	EXPECT_EQ(after_counter.load(), 50) << "Scheduler unable to process tasks after internally caught exception: " << after_counter.load()
	                                    << "/50";
}

// ---------------------------------------------------------------------------
// MultipleWorkersHandleInternalExceptions
// All workers processing tasks that catch internal exceptions must continue
// processing subsequent work.
// ---------------------------------------------------------------------------
TEST(SchedulerExceptionsTest, MultipleWorkersHandleInternalExceptions)
{
	CpuThreadPool scheduler(4);

	std::atomic<int> exception_tasks_done{ 0 };
	std::atomic<int> followup_tasks_done{ 0 };
	constexpr int kNumExceptionTasks = 100;

	for (int i = 0; i < kNumExceptionTasks; ++i)
	{
		scheduler.Submit([&exception_tasks_done]() {
			try
			{
				if (exception_tasks_done.load(std::memory_order_relaxed) % 3 == 0)
					throw std::logic_error("periodic internal exception");
			}
			catch (...)
			{
			}
			exception_tasks_done.fetch_add(1, std::memory_order_release);
		});
	}

	auto start = std::chrono::steady_clock::now();
	while (exception_tasks_done.load(std::memory_order_acquire) < kNumExceptionTasks && std::chrono::steady_clock::now() - start < 5s)
		std::this_thread::yield();

	ASSERT_EQ(exception_tasks_done.load(), kNumExceptionTasks) << "Exception-handling tasks did not all complete";

	// Submit follow-up work to verify scheduler health.
	for (int i = 0; i < 200; ++i)
	{
		scheduler.Submit([&followup_tasks_done]() { followup_tasks_done.fetch_add(1, std::memory_order_relaxed); });
	}

	start = std::chrono::steady_clock::now();
	while (followup_tasks_done.load(std::memory_order_acquire) < 200 && std::chrono::steady_clock::now() - start < 5s)
		std::this_thread::yield();

	EXPECT_EQ(followup_tasks_done.load(), 200) << "Scheduler unhealthy after multiple workers handled internal exceptions: "
	                                           << followup_tasks_done.load() << "/200";
}

// ---------------------------------------------------------------------------
// AffinityJobCaughtExceptionWorkerRemainsHealthy
// An affinity task that catches its own exception must not corrupt the worker's
// local queue. Follow-up affinity tasks must still execute on the same worker.
// ---------------------------------------------------------------------------
TEST(SchedulerExceptionsTest, AffinityJobCaughtExceptionWorkerRemainsHealthy)
{
	CpuThreadPool scheduler(2);

	std::atomic<bool> outer_done{ false };
	std::thread::id outer_tid;
	std::atomic<int> inner_done{ 0 };
	std::thread::id inner_tid;

	scheduler.Submit([&scheduler, &outer_done, &outer_tid, &inner_done, &inner_tid]() {
		outer_tid = std::this_thread::get_id();
		auto ctx = scheduler.CaptureContext();
		ASSERT_TRUE(ctx.IsValid());

		// Submit an affinity task that catches its own exception.
		scheduler.SubmitIn(ctx, []() {
			try
			{
				throw std::runtime_error("affinity internal exception");
			}
			catch (...)
			{
			}
		});

		// Follow-up affinity task to verify worker is still healthy.
		scheduler.SubmitIn(ctx, [&inner_done, &inner_tid]() {
			inner_tid = std::this_thread::get_id();
			inner_done.fetch_add(1, std::memory_order_release);
		});

		outer_done.store(true, std::memory_order_release);
	});

	auto start = std::chrono::steady_clock::now();
	while (inner_done.load(std::memory_order_acquire) < 1 && std::chrono::steady_clock::now() - start < 5s)
		std::this_thread::yield();

	EXPECT_EQ(inner_done.load(), 1) << "Follow-up affinity task did not complete after caught exception";
	EXPECT_EQ(outer_tid, inner_tid) << "Affinity worker changed after internally caught exception";
}
