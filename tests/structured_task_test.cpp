#include "../src/async_runtime.h"
#include "../src/task_scope.h"
#include "coro_task.h"

#include <array>
#include <atomic>
#include <chrono>
#include <coroutine>
#include <deque>
#include <gtest/gtest.h>
#include <latch>
#include <optional>
#include <semaphore>
#include <stdexcept>
#include <thread>
#include <vector>

using namespace prism;
using namespace std::chrono_literals;

namespace
{
	// Only TaskScope may submit a child with group bookkeeping.
	template <typename Pool>
	concept AcceptsScopedJob = requires(Pool& pool, detail::ScopedJob job) { pool.Submit(std::move(job)); }
	    || requires(Pool& pool, detail::ScopedJob job) { pool.template Submit<SubmitPolicy::PreferIdle>(std::move(job)); }
	    || requires(Pool& pool, detail::ScopedJob job) { pool.SubmitIn({ }, std::move(job)); }
	    || requires(Pool& pool, detail::ScopedJob job) { pool.SubmitContinuation({ }, std::move(job)); };

	static_assert(!AcceptsScopedJob<CpuThreadPool>);

	template <typename Pred>
	bool WaitUntil(Pred pred, std::chrono::milliseconds timeout = 5s)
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

	struct ManualExecutor
	{
		std::deque<InlineJob> jobs;

		bool run_inline = false;

		void Submit(InlineJob job)
		{
			if (run_inline)
				job();
			else
				jobs.push_back(std::move(job));
		}

		void RunOne()
		{
			ASSERT_FALSE(jobs.empty());
			auto job = std::move(jobs.front());
			jobs.pop_front();
			job();
		}
	};

	class InlineExecutor
	{
	public:
		using Job = InlineJob;

		void Submit(Job work) { work(); }
	};
}

TEST(StructuredTaskTest, SerialExecutorPreservesSubmissionOrder)
{
	SerialExecutor lane;
	std::mutex mutex;
	std::vector<int> observed;
	std::atomic<int> done{ 0 };

	for (int i = 0; i < 8; ++i)
	{
		lane.Submit([&mutex, &observed, &done, i] {
			std::lock_guard lock(mutex);
			observed.push_back(i);
			done.fetch_add(1, std::memory_order_release);
		});
	}

	ASSERT_TRUE(WaitUntil([&done] { return done.load(std::memory_order_acquire) == 8; }));
	EXPECT_TRUE(WaitUntil([&] { return lane.Done(); }));
	EXPECT_EQ(observed, (std::vector<int>{ 0, 1, 2, 3, 4, 5, 6, 7 }));
}

TEST(StructuredTaskTest, BlockingExecutorRunsSubmittedWork)
{
	BlockingExecutor executor;
	std::binary_semaphore finished(0);
	std::atomic<int> value{ 0 };

	executor.Submit([&] {
		value.store(7, std::memory_order_release);
		finished.release();
	});

	ASSERT_TRUE(finished.try_acquire_for(5s));
	EXPECT_EQ(value.load(std::memory_order_acquire), 7);
}

TEST(StructuredTaskTest, CpuThreadPoolRunsSubmittedWork)
{
	CpuThreadPool scheduler(2);
	std::binary_semaphore finished(0);
	std::atomic<int> value{ 0 };

	scheduler.Submit([&] {
		value.store(11, std::memory_order_release);
		finished.release();
	});

	ASSERT_TRUE(finished.try_acquire_for(5s));
	EXPECT_EQ(value.load(std::memory_order_acquire), 11);
}

TEST(StructuredTaskTest, AsyncRuntimeConstructsAndDrainsResources)
{
	std::binary_semaphore blocking_done(0);
	std::binary_semaphore serial_done(0);
	std::binary_semaphore cpu_done(0);

	{
		CpuThreadPool scheduler(2);
		AsyncRuntime runtime(scheduler);

		runtime.BlockingIoExecutor().Submit([&] { blocking_done.release(); });
		runtime.SerialFileExecutor().Submit([&] { serial_done.release(); });
		runtime.CpuExecutor().Submit([&] { cpu_done.release(); });

		ASSERT_TRUE(blocking_done.try_acquire_for(5s));
		ASSERT_TRUE(serial_done.try_acquire_for(5s));
		ASSERT_TRUE(cpu_done.try_acquire_for(5s));
		EXPECT_TRUE(runtime.BlockingIoExecutor().Empty());
		EXPECT_TRUE(runtime.CompactionExecutor().Empty());
		// The callback signals before the serial worker clears its running flag.
		EXPECT_TRUE(WaitUntil([&] { return runtime.SerialFileExecutor().Done(); }));
	}
}

TEST(StructuredTaskTest, ExecutorRefSubmitsToWrappedExecutor)
{
	InlineExecutor executor;
	ExecutorRef scheduler(executor);
	std::atomic<int> submitted{ 0 };

	scheduler.Submit([&submitted] { submitted.fetch_add(1, std::memory_order_relaxed); });

	EXPECT_EQ(submitted.load(std::memory_order_relaxed), 1);
}

TEST(StructuredTaskTest, TaskScopeSubmitsAndJoinsChildren)
{
	BlockingExecutor executor;
	std::binary_semaphore entered(0);
	std::binary_semaphore release(0);
	std::binary_semaphore destroyed(0);
	std::atomic<bool> destroy_done{ false };

	auto scope = std::make_unique<TaskScope>(executor);
	scope->Submit([&](StopToken) {
		entered.release();
		release.acquire();
	});

	ASSERT_TRUE(entered.try_acquire_for(5s));

	std::thread destroy_thread([&] {
		scope.reset();
		destroy_done.store(true, std::memory_order_release);
		destroyed.release();
	});

	std::this_thread::yield();
	EXPECT_FALSE(destroy_done.load(std::memory_order_acquire));

	release.release();
	ASSERT_TRUE(destroyed.try_acquire_for(5s));
	destroy_thread.join();
	EXPECT_TRUE(destroy_done.load(std::memory_order_acquire));
}

TEST(StructuredTaskTest, WorkerJoinsChildrenOnItsOwnPool)
{
	std::binary_semaphore joined(0);
	std::atomic<int> completed{ 0 };
	CpuThreadPool pool(2);

	pool.Submit([&] {
		TaskScope scope(pool);
		for (int i = 0; i < 8; ++i)
			scope.Submit([&] { completed.fetch_add(1, std::memory_order_relaxed); });
		scope.Join();
		joined.release();
	});

	ASSERT_TRUE(joined.try_acquire_for(5s));
	EXPECT_EQ(completed.load(std::memory_order_relaxed), 8);
}

TEST(StructuredTaskTest, JoinClaimsChildrenWhileOnlyPeerIsBusy)
{
	std::binary_semaphore busy(0), release(0), joined(0);
	std::array<std::atomic<int>, 8> visits{ };
	CpuThreadPool pool(2);
	pool.Submit([&] {
		busy.release();
		release.acquire();
	});
	const bool occupied = busy.try_acquire_for(5s);
	if (!occupied)
		release.release();
	ASSERT_TRUE(occupied);

	pool.Submit([&] {
		TaskScope scope(pool);
		for (std::size_t i = 0; i < visits.size(); ++i)
			scope.Submit([&, i] { ++visits[i]; });
		scope.Join();
		joined.release();
	});
	const bool completed = joined.try_acquire_for(5s);
	release.release();
	ASSERT_TRUE(completed);
	for (const auto& count : visits)
		EXPECT_EQ(count.load(), 1);
}

TEST(StructuredTaskTest, JoinAsyncFreesEveryWorkerForItsQueuedChildren)
{
	constexpr int workers = 4;
	std::array<std::optional<tests::Task<void>>, workers> parents;
	std::latch submitted(workers);
	std::latch suspended(workers);
	std::atomic<int> completed{ 0 };
	CpuThreadPool pool(workers);

	auto parent = [&]() -> tests::Task<void> {
		TaskScope scope(pool);
		scope.Submit([&] { ++completed; });
		submitted.arrive_and_wait();
		co_await scope.JoinAsync();
		EXPECT_EQ(scope.InFlight(), 0);
		EXPECT_EQ(CpuThreadPool::Current(), &pool);
	};

	for (auto& task : parents)
	{
		pool.Submit([&] {
			task.emplace(parent());
			// Keep every worker occupied until all four awaits have returned
			// to their callers. No worker can run a child before this point.
			suspended.arrive_and_wait();
		});
	}

	ASSERT_TRUE(WaitUntil([&] { return suspended.try_wait(); }));
	for (auto& task : parents)
		ASSERT_TRUE(task->SyncWaitFor(5s));
	EXPECT_EQ(completed.load(), workers);
}

TEST(StructuredTaskTest, JoinAsyncPublishesResultsToAllWaitersAndAllowsReuse)
{
	ManualExecutor executor;
	TaskScope scope(executor);
	int result = 0;
	int resumed = 0;
	auto wait = [&]() -> tests::Task<void> {
		co_await scope.JoinAsync();
		EXPECT_EQ(result, 42);
		EXPECT_EQ(scope.QuarantineSink().Count(Quarantine::EntryKind::kException), 1);
		++resumed;
	};

	auto operation = scope.SubmitOperation([] { return 42; }, [&](int value) { result = value; });
	scope.Submit([] { throw std::runtime_error("child"); });
	auto first = wait();
	auto second = wait();
	executor.RunOne();
	EXPECT_TRUE(operation->WasApplied());
	EXPECT_EQ(executor.jobs.size(), 1);
	executor.RunOne();
	scope.Join();
	EXPECT_EQ(resumed, 0);
	ASSERT_EQ(executor.jobs.size(), 2);
	executor.RunOne();
	executor.RunOne();
	EXPECT_EQ(resumed, 2);

	auto ready = wait();
	EXPECT_EQ(resumed, 3);
	scope.Submit([&] { FAIL() << "cancelled child ran"; });
	auto cancelled = wait();
	scope.RequestStop();
	executor.RunOne();
	EXPECT_EQ(scope.QuarantineSink().Count(Quarantine::EntryKind::kCancelled), 1);
	executor.RunOne();
	EXPECT_EQ(resumed, 4);
	EXPECT_TRUE(executor.jobs.empty());
}

TEST(StructuredTaskTest, DestroyedJoinAsyncWaitersAreSkippedBeforeAndAfterPosting)
{
	ManualExecutor executor;
	TaskScope scope(executor);
	scope.Submit([] { });
	auto wait = [&]() -> tests::Task<void> {
		co_await scope.JoinAsync();
		ADD_FAILURE() << "resumed an abandoned wait";
	};

	{
		auto abandoned = wait();
	}
	{
		auto queued = wait();
		executor.RunOne();
		ASSERT_EQ(executor.jobs.size(), 1);
	}
	executor.RunOne();
	EXPECT_TRUE(executor.jobs.empty());
	EXPECT_EQ(scope.InFlight(), 0);
}

TEST(StructuredTaskTest, JoinAsyncRechecksCompletionDuringRegistration)
{
	ManualExecutor executor;
	TaskScope scope(executor);
	scope.Submit([] { });
	auto waiter = scope.JoinAsync();
	EXPECT_FALSE(waiter.await_ready());
	executor.RunOne();
	waiter.await_suspend(std::noop_coroutine());
	ASSERT_EQ(executor.jobs.size(), 1);
	executor.RunOne();
	EXPECT_TRUE(executor.jobs.empty());
}

TEST(StructuredTaskTest, InlineResumeMayDestroyScopeWithAnotherWaiter)
{
	ManualExecutor executor;
	auto scope = std::make_unique<TaskScope>(executor);
	scope->Submit([] { });
	int resumed = 0;
	auto parent = [&]() -> tests::Task<void> {
		co_await scope->JoinAsync();
		scope.reset();
		++resumed;
	};

	auto first = parent();
	auto second = parent();
	executor.run_inline = true;
	executor.RunOne();
	EXPECT_FALSE(scope);
	EXPECT_EQ(resumed, 2);
}

TEST(StructuredTaskTest, JoinAsyncReturnsToCallingPoolAfterForeignCompletion)
{
	ManualExecutor executor;
	TaskScope scope(executor);
	int value = 0;
	scope.Submit([&] { value = 42; });
	std::optional<tests::Task<void>> task;
	std::binary_semaphore registered(0);
	CpuThreadPool pool(2);
	auto parent = [&]() -> tests::Task<void> {
		co_await scope.JoinAsync();
		EXPECT_EQ(CpuThreadPool::Current(), &pool);
		EXPECT_EQ(value, 42);
	};

	pool.Submit([&] {
		task.emplace(parent());
		registered.release();
	});
	ASSERT_TRUE(registered.try_acquire_for(5s));
	executor.RunOne();
	EXPECT_TRUE(executor.jobs.empty());
	EXPECT_TRUE(task->SyncWaitFor(5s));
}

TEST(StructuredTaskTest, JoinAsyncUsesRuntimeCpuForExternalCaller)
{
	CpuThreadPool pool(2);
	AsyncRuntime runtime(pool);
	std::binary_semaphore release(0);
	TaskScope scope(runtime.BlockingIoExecutor());
	scope.Submit([&] { release.acquire(); });
	auto parent = [&]() -> tests::Task<void> {
		co_await scope.JoinAsync();
		EXPECT_EQ(CpuThreadPool::Current(), &pool);
	};
	auto task = parent();
	release.release();
	EXPECT_TRUE(task.SyncWaitFor(5s));
}

TEST(StructuredTaskTest, ReadyJoinAsyncYieldsToQueuedWorkOnBudgetExhaustion)
{
	std::binary_semaphore held(0), release(0), started(0);
	std::atomic<int> progress{ 0 }, observed{ -1 };
	std::optional<tests::Task<void>> task;
	CpuThreadPool pool(2);
	pool.Submit([&] {
		held.release();
		release.acquire();
	});
	held.acquire();

	auto parent = [&]() -> tests::Task<void> {
		TaskScope scope(pool);
		pool.Submit([&] { observed.store(progress.load()); });
		for (std::size_t i = 0; i < 2 * CpuThreadPool::kInlineBudget; ++i)
		{
			co_await scope.JoinAsync();
			++progress;
		}
	};
	pool.Submit([&] {
		task.emplace(parent());
		started.release();
	});

	started.acquire();
	EXPECT_TRUE(task->SyncWaitFor(5s));
	EXPECT_GT(observed.load(), 0);
	EXPECT_LE(observed.load(), static_cast<int>(CpuThreadPool::kInlineBudget));
	release.release();
}

TEST(StructuredTaskTest, RejectedChildDoesNotLeaveOutstandingWork)
{
	struct RejectingExecutor
	{
		void Submit(InlineJob) { throw std::runtime_error("rejected"); }
	} executor;
	TaskScope scope(executor);
	EXPECT_THROW(scope.Submit([] { }), std::runtime_error);
	EXPECT_THROW(scope.SubmitOperation([] { return 1; }, [](int) { }), std::runtime_error);
	EXPECT_EQ(scope.InFlight(), 0);
}

TEST(StructuredTaskTest, NestedScopesObserveParentStopPropagation)
{
	InlineExecutor executor;
	StopSource parent_source;
	TaskScope parent_scope(executor, parent_source);
	TaskScope child_scope(executor, parent_scope.GetStopToken());
	std::atomic<bool> child_saw_stop{ false };

	parent_source.RequestStop();
	child_scope.Submit([&](StopToken token) { child_saw_stop.store(token.CheckStop(), std::memory_order_release); });

	child_scope.Join();
	EXPECT_TRUE(child_scope.StopRequested());
	EXPECT_FALSE(child_saw_stop.load(std::memory_order_acquire));
	EXPECT_EQ(child_scope.QuarantineSink().Count(Quarantine::EntryKind::kCancelled), 1);
}

TEST(StructuredTaskTest, ChildScopeDestructorCleansUpBeforeParentReturns)
{
	BlockingExecutor executor;
	std::binary_semaphore child_started(0);
	std::binary_semaphore unblock_child(0);
	std::binary_semaphore child_destroyed(0);
	std::atomic<bool> child_destroy_done{ false };

	TaskScope parent_scope(executor);
	auto child_scope = std::make_unique<TaskScope>(executor, parent_scope.GetStopToken());
	child_scope->Submit([&](StopToken) {
		child_started.release();
		unblock_child.acquire();
	});

	ASSERT_TRUE(child_started.try_acquire_for(5s));

	std::thread child_destroy_thread([&] {
		child_scope.reset();
		child_destroy_done.store(true, std::memory_order_release);
		child_destroyed.release();
	});

	std::this_thread::yield();
	EXPECT_FALSE(child_destroy_done.load(std::memory_order_acquire));

	unblock_child.release();
	ASSERT_TRUE(child_destroyed.try_acquire_for(5s));
	child_destroy_thread.join();
	EXPECT_TRUE(child_destroy_done.load(std::memory_order_acquire));
}
