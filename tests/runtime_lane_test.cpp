// runtime_lane_test.cpp -- Regression tests for lane isolation
//
// Check progress and queue behavior across blocking I/O, CPU, write and
// compaction workers, including configurations with tight thread budgets.

#include "async_runtime.h"
#include "compaction_controller.h"

#include "db_impl.h"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <filesystem>
#include <functional>
#include <gtest/gtest.h>
#include <memory>
#include <semaphore>
#include <string>
#include <thread>

namespace prism::tests
{

	using namespace std::chrono_literals;

	namespace
	{

		template <typename Pred>
		bool WaitUntil(Pred pred, std::chrono::milliseconds timeout = 10s)
		{
			auto start = std::chrono::steady_clock::now();
			while (std::chrono::steady_clock::now() - start < timeout)
			{
				if (pred())
				{
					return true;
				}
				std::this_thread::yield();
			}
			return pred();
		}

		void FillUntilImmutable(DBImpl* db, const std::string& prefix)
		{
			for (int i = 0; i < 64; ++i)
			{
				ASSERT_TRUE(db->Put(prefix + std::to_string(i), std::string(64, 'q')).ok());
				if (db->TEST_HasImmutableMemTable())
				{
					return;
				}
			}
			FAIL() << "immutable memtable was not created";
		}

	}

	// ===========================================================================
	// Test 1: Blocking I/O, writes and compaction use separate workers.
	TEST(RuntimeLaneTest, IoAndCompactionExecutorsAreSeparate)
	{
		CpuThreadPool scheduler(2);
		AsyncRuntime runtime(scheduler);

		EXPECT_NE(&runtime.BlockingIoExecutor(), &runtime.CompactionExecutor());

		{
			std::binary_semaphore done(0);
			runtime.BlockingIoExecutor().Submit([&done] { done.release(); });
			EXPECT_TRUE(done.try_acquire_for(5s));
		}

		{
			std::binary_semaphore done(0);
			runtime.CompactionExecutor().Submit([&done] { done.release(); });
			EXPECT_TRUE(done.try_acquire_for(5s));
		}

		{
			std::binary_semaphore done(0);
			runtime.DbWriteExecutor().Submit([&] {
				EXPECT_TRUE(runtime.DbWriteExecutor().IsCurrentWorker());
				done.release();
			});
			EXPECT_TRUE(done.try_acquire_for(5s));
		}
	}

	TEST(RuntimeLaneTest, BlockingIoReentrantWorkCanRunInline)
	{
		CpuThreadPool scheduler(1);
		AsyncRuntimeOptions options;
		options.blocking_io_threads = 1;
		AsyncRuntime runtime(scheduler, options);

		std::binary_semaphore done(0);
		std::atomic<int> step{ 0 };
		bool external_ran = false;
		EXPECT_FALSE(runtime.BlockingIoExecutor().TryRunInline([&] { external_ran = true; }));
		EXPECT_FALSE(external_ran);
		runtime.BlockingIoExecutor().Submit([&] {
			EXPECT_TRUE(runtime.BlockingIoExecutor().IsCurrentWorker());
			step.store(1, std::memory_order_relaxed);
			EXPECT_TRUE(runtime.BlockingIoExecutor().TryRunInline([&] {
				EXPECT_TRUE(runtime.BlockingIoExecutor().IsCurrentWorker());
				EXPECT_EQ(step.load(std::memory_order_relaxed), 1);
				step.store(2, std::memory_order_relaxed);
			}));
			EXPECT_EQ(step.load(std::memory_order_relaxed), 2);
			done.release();
		});

		ASSERT_TRUE(done.try_acquire_for(5s));
		EXPECT_EQ(step.load(std::memory_order_relaxed), 2);
	}

	// ===========================================================================
	// Test 2: Foreground Progress During Compaction
	//
	// Verifies that foreground read work can complete while compaction work is
	// occupying the compaction executor.  Without lane isolation the foreground
	// work would be serialized behind the long-running compaction job.
	// ===========================================================================
	TEST(RuntimeLaneTest, ForegroundProgressDuringBackgroundCompaction)
	{
		CpuThreadPool scheduler(2);
		AsyncRuntime runtime(scheduler);

		std::binary_semaphore compaction_started(0);
		std::binary_semaphore allow_compaction_finish(0);
		std::atomic<bool> compaction_finished{ false };

		runtime.CompactionExecutor().Submit([&] {
			compaction_started.release();
			allow_compaction_finish.acquire();
			compaction_finished.store(true, std::memory_order_release);
		});

		ASSERT_TRUE(compaction_started.try_acquire_for(5s));

		std::binary_semaphore read_done(0);
		runtime.CpuExecutor().Submit([&read_done] { read_done.release(); });

		EXPECT_TRUE(read_done.try_acquire_for(5s)) << "foreground read was blocked behind compaction — lane isolation broken";

		EXPECT_FALSE(compaction_finished.load(std::memory_order_acquire));

		allow_compaction_finish.release();
		EXPECT_TRUE(WaitUntil([&compaction_finished] { return compaction_finished.load(); }, 5s));
	}

	TEST(RuntimeLaneTest, CpuExecutorBypassesBusyBlockingIoLane)
	{
		CpuThreadPool scheduler(4);
		AsyncRuntime runtime(scheduler);

		constexpr int kReadWorkers = 4;
		std::counting_semaphore<kReadWorkers> read_started(0);
		std::counting_semaphore<kReadWorkers> release_reads(0);

		for (int i = 0; i < kReadWorkers; ++i)
		{
			runtime.BlockingIoExecutor().Submit([&] {
				read_started.release();
				release_reads.acquire();
			});
		}

		for (int i = 0; i < kReadWorkers; ++i)
		{
			ASSERT_TRUE(read_started.try_acquire_for(5s));
		}

		std::binary_semaphore foreground_done(0);
		runtime.CpuExecutor().Submit([&] { foreground_done.release(); });
		EXPECT_TRUE(foreground_done.try_acquire_for(5s)) << "foreground DB work was blocked behind blocking I/O work";

		for (int i = 0; i < kReadWorkers; ++i)
		{
			release_reads.release();
		}
	}

	// ===========================================================================
	// Test 3: Compaction Single-Flight Preservation
	//
	// Default runtimes still use one shared worker for both kinds of work.
	TEST(RuntimeLaneTest, CompactionRemainsSingleFlight)
	{
		std::error_code ec;
		std::filesystem::remove_all("test_compaction_single_flight", ec);

		Options options;
		options.create_if_missing = true;
		options.write_buffer_size = 128;

		auto open = DBImpl::OpenInternal(options, "test_compaction_single_flight");
		ASSERT_TRUE(open.has_value()) << open.error().ToString();
		auto db = std::move(open.value());
		auto* impl = db.get();

		impl->TEST_HoldBackgroundCompaction(true);

		FillUntilImmutable(impl, "single");
		ASSERT_TRUE(WaitUntil([impl] { return impl->TEST_BackgroundCompactionStartCount() >= 1; }, 5s));

		ASSERT_TRUE(impl->TEST_HasInFlightCompaction());

		int start_count_before = impl->TEST_BackgroundCompactionStartCount();
		impl->TEST_ScheduleCompaction();

		EXPECT_EQ(impl->TEST_BackgroundCompactionStartCount(), start_count_before)
		    << "a second compaction was started while one was already in-flight — "
		       "single-flight invariant broken";

		impl->TEST_HoldBackgroundCompaction(false);
		ASSERT_TRUE(WaitUntil([impl] { return !impl->TEST_HasInFlightCompaction(); }, 5s));

		EXPECT_FALSE(impl->TEST_HasInFlightCompaction());

		std::filesystem::remove_all("test_compaction_single_flight", ec);
	}

	// ===========================================================================
	// Test 4: No Lost Wakeups Under Lane Isolation
	//
	// Verifies that work submitted concurrently to blocking I/O and the
	// compaction lane both complete correctly (no lost wakeups).  Uses
	// semaphore-based synchronization to avoid ASan false positives from
	// coroutine cross-thread stack access.
	//
	// Without lane isolation, work submitted to the same executor would
	// be serialized. With separate lanes, both sets of work must make
	// progress concurrently and complete without hang.
	// ===========================================================================
	TEST(RuntimeLaneTest, NoLostWakeupsWithSeparateLanes)
	{
		constexpr int kNumWorkItems = 100;
		std::atomic<int> read_counter{ 0 };
		std::atomic<int> compaction_counter{ 0 };
		std::atomic<int> reads_left{ kNumWorkItems };
		std::atomic<int> compactions_left{ kNumWorkItems };
		std::binary_semaphore read_all_done(0);
		std::binary_semaphore compaction_all_done(0);
		CpuThreadPool scheduler(4);
		AsyncRuntime runtime(scheduler);

		// Shards can finish out of order. The last submitted job may finish
		// while other workers are still updating the sum.
		for (int i = 0; i < kNumWorkItems; ++i)
		{
			runtime.BlockingIoExecutor().Submit([&, i] {
				read_counter.fetch_add(i, std::memory_order_relaxed);
				if (reads_left.fetch_sub(1, std::memory_order_acq_rel) == 1)
					read_all_done.release();
			});
			runtime.CompactionExecutor().Submit([&, i] {
				compaction_counter.fetch_add(i * 2, std::memory_order_relaxed);
				if (compactions_left.fetch_sub(1, std::memory_order_acq_rel) == 1)
					compaction_all_done.release();
			});
		}

		EXPECT_TRUE(read_all_done.try_acquire_for(10s)) << "blocking I/O work did not complete — possible lost wakeup";
		EXPECT_TRUE(compaction_all_done.try_acquire_for(10s)) << "compaction-lane work did not complete — possible lost wakeup";

		constexpr int kExpectedReadSum = kNumWorkItems * (kNumWorkItems - 1) / 2;
		constexpr int kExpectedCompactionSum = kNumWorkItems * (kNumWorkItems - 1) / 2 * 2;

		EXPECT_EQ(read_counter.load(), kExpectedReadSum)
		    << "blocking I/O work produced wrong result — possible lost wakeup or double-execution";
		EXPECT_EQ(compaction_counter.load(), kExpectedCompactionSum)
		    << "compaction-lane work produced wrong result — possible lost wakeup or double-execution";
	}

	// Regression: a worker that was never notified must still reach the idle
	// rescan loop. The lone child stays below the share threshold, so only a
	// peer rescan can move it off the blocked owner's queue — previously a
	// never-woken peer blocked on its initial acquire forever.
	TEST(RuntimeLaneTest, BlockingFreshPoolNeverWokenPeerRescuesStrandedChild)
	{
		std::binary_semaphore owner_blocked(0), release_owner(0), child_done(0);
		BlockingExecutor executor(4);
		executor.Submit([&] {
			executor.Submit([&] { child_done.release(); });
			owner_blocked.release();
			release_owner.acquire();
		});
		ASSERT_TRUE(owner_blocked.try_acquire_for(5s));
		// The owner cannot drain its own shard while blocked inside the job.
		const bool rescued = child_done.try_acquire_for(2s);
		release_owner.release(); // Unblock the owner even on failure, so a broken rescan fails rather than hangs.
		EXPECT_TRUE(rescued) << "child stayed queued behind the blocked owner — a never-woken peer never reached the rescan loop";
	}

	TEST(RuntimeLaneTest, BlockingFanoutWakesSleepingPeers)
	{
		constexpr int kJobs = 1024;
		std::atomic<int> completed{ 0 };
		std::binary_semaphore release_owner(0);
		BlockingExecutor executor(4);
		executor.Submit([&] {
			for (int i = 0; i < kJobs; ++i)
				executor.Submit([&] { completed.fetch_add(1, std::memory_order_release); });
			release_owner.acquire();
		});
		const bool drained = WaitUntil([&] { return completed.load(std::memory_order_acquire) == kJobs; }, 2s);
		release_owner.release();
		EXPECT_TRUE(drained);
	}

	// ===========================================================================
	// Test 5: Overall Lane Thread Budget
	// ===========================================================================
	TEST(RuntimeLaneTest, DefaultLaneCountIsUncappedWithoutBudget)
	{
		CpuThreadPool scheduler(2);
		AsyncRuntime runtime(scheduler);

		EXPECT_EQ(runtime.LaneThreadCount(), 7);
		EXPECT_EQ(runtime.FlushExecutor(), nullptr);
		EXPECT_EQ(runtime.BlockingIoExecutor().WorkerCount(), 4);
		EXPECT_EQ(runtime.CompactionExecutor().WorkerCount(), 1);
	}

	TEST(RuntimeLaneTest, ParallelFlushReservesOneWorkerWithinTheLaneBudget)
	{
		CpuThreadPool pool(2);
		for (const auto budget : { 0u, 2u, 4u, 5u, 7u })
		{
			SCOPED_TRACE(budget);
			AsyncRuntime runtime(pool, { .max_lane_threads = budget, .enable_parallel_flush = true });
			const bool separate = budget == 0 || budget >= 5;
			EXPECT_EQ(runtime.LaneThreadCount(), budget == 0 ? 8u : std::max(4u, budget));
			EXPECT_EQ(runtime.BlockingIoExecutor().WorkerCount(), budget == 0 ? 4u : budget > 5 ? budget - 4 : 1u);
			ASSERT_EQ(runtime.FlushExecutor() != nullptr, separate);
			if (!separate)
				continue;
			EXPECT_NE(runtime.FlushExecutor(), &runtime.CompactionExecutor());
			EXPECT_NE(runtime.FlushExecutor(), &runtime.BlockingIoExecutor());
			EXPECT_EQ(runtime.FlushExecutor()->WorkerCount(), 1u);
			std::binary_semaphore done(0);
			runtime.FlushExecutor()->Submit([&] {
				EXPECT_TRUE(runtime.IsCurrentWorker());
				EXPECT_TRUE(AsyncRuntime::IsDedicatedWorker());
				EXPECT_FALSE(runtime.CompactionExecutor().IsCurrentWorker());
				done.release();
			});
			done.acquire();
		}
	}

	TEST(RuntimeLaneTest, LaneThreadBudgetCapsBlockingIo)
	{
		CpuThreadPool scheduler(2);
		AsyncRuntimeOptions options;
		options.max_lane_threads = 5;
		AsyncRuntime runtime(scheduler, options);

		EXPECT_EQ(runtime.LaneThreadCount(), 5);
		EXPECT_EQ(runtime.BlockingIoExecutor().WorkerCount(), 2);
		EXPECT_EQ(runtime.CompactionExecutor().WorkerCount(), 1);

		for (auto* executor : { &runtime.BlockingIoExecutor(), &runtime.CompactionExecutor() })
		{
			std::binary_semaphore done(0);
			executor->Submit([&done] { done.release(); });
			EXPECT_TRUE(done.try_acquire_for(5s));
		}
	}

	TEST(RuntimeLaneTest, LaneThreadBudgetBelowMinimumKeepsMinimumLanes)
	{
		CpuThreadPool scheduler(2);
		AsyncRuntimeOptions options;
		options.max_lane_threads = 2;
		AsyncRuntime runtime(scheduler, options);

		EXPECT_EQ(runtime.LaneThreadCount(), 4);
		EXPECT_EQ(runtime.BlockingIoExecutor().WorkerCount(), 1);
	}

	TEST(RuntimeLaneTest, LaneThreadBudgetNormalizesZeroIoWorkers)
	{
		CpuThreadPool scheduler(2);
		AsyncRuntimeOptions options;
		options.blocking_io_threads = 0;
		options.max_lane_threads = 8;
		AsyncRuntime runtime(scheduler, options);
		EXPECT_EQ(runtime.LaneThreadCount(), 4);
		EXPECT_EQ(runtime.BlockingIoExecutor().WorkerCount(), 1);
	}

	TEST(RuntimeLaneTest, SerialTimersWakeForEarlierDeadlinesAndDrainOnStop)
	{
		std::binary_semaphore immediate(0), earlier(0);
		int drained = 0;
		{
			SerialExecutor executor;
			executor.SubmitAfter(1h, [&] { ++drained; });
			EXPECT_FALSE(executor.Empty());
			EXPECT_FALSE(executor.Done());
			executor.Submit([&] { immediate.release(); });
			EXPECT_TRUE(immediate.try_acquire_for(2s));
			const auto start = std::chrono::steady_clock::now();
			executor.SubmitAfter(2ms, [&] { earlier.release(); });
			EXPECT_TRUE(earlier.try_acquire_for(2s));
			EXPECT_GE(std::chrono::steady_clock::now() - start, 2ms);
		}
		EXPECT_EQ(drained, 1);
	}

	TEST(RuntimeLaneTest, WriteLaneAcceptsWorkAcrossPollAndSleepTransitions)
	{
		for (auto budget : { 0us, 5us })
		{
			std::binary_semaphore done(0);
			CpuThreadPool cpu(2);
			AsyncRuntime runtime(cpu, { .write_spin_budget = budget });
			auto& writes = runtime.DbWriteExecutor();
			for (int i = 0; i < 1024; ++i)
			{
				if (i % 32 == 0)
					std::this_thread::sleep_for(50us);
				writes.Submit([&] {
					EXPECT_TRUE(writes.IsCurrentWorker());
					done.release();
				});
				ASSERT_TRUE(done.try_acquire_for(2s));
			}
			writes.SubmitAfter(1ms, [&] { done.release(); });
			EXPECT_TRUE(done.try_acquire_for(2s));
		}
	}

} // namespace prism::tests
