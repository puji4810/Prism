// async_op_test.cpp
//
// Deterministic regression test for the AsyncOp<T> completion-before-suspension handshake.
//
// Design:
//   InlineScheduler::Submit(job) executes the job IMMEDIATELY on the calling thread, inline,
//   before returning.  Because Submit is called from inside await_suspend(), the worker lambda
//   therefore runs to completion – including its CAS kSuspending→kCompleted – *before*
//   await_suspend() attempts its own CAS kSuspending→kSuspended.
//
//   This deterministically exercises the "worker wins" fast-path every single time:
//     1. await_suspend() calls scheduler_.Submit(lambda).
//     2. InlineScheduler::Submit runs lambda immediately: stores result, CAS kSuspending→kCompleted.
//     3. Submit returns.  await_suspend() now tries CAS kSuspending→kSuspended — fails (state is kCompleted).
//     4. await_suspend() returns false → coroutine is NOT suspended, continues immediately.
//     5. await_resume() retrieves the result normally.
//
//   Prior to the three-state handshake fix, step 4 would call handle.resume() while the coroutine
//   was still inside await_suspend(), causing resume-before-suspension UB / guaranteed hang.
//
//   The loop (10 000 iterations) proves the fix is stable: any regression would reliably manifest
//   as a crash, assertion failure, or infinite hang under ASan/LSan.

#include "async_op.h"
#include "async_runtime.h"
#include "coro_task.h"

#include <algorithm>
#include <atomic>
#include <semaphore>
#include <vector>
#include <chrono>
#include <deque>
#include <stdexcept>
#include <string>

#include <gtest/gtest.h>

namespace prism::tests
{

	// ---------------------------------------------------------------------------
	// InlineScheduler: executes every job synchronously on the calling thread.
	// ---------------------------------------------------------------------------
	class InlineScheduler
	{
	public:
		using Job = InlineJob;

		void Submit(Job job) { job(); }
	};

	class ManualScheduler
	{
	public:
		using Job = InlineJob;

		void Submit(Job job) { queue_.push_back(std::move(job)); }

		bool Empty() const { return queue_.empty(); }
		std::size_t Size() const { return queue_.size(); }

		void RunOne()
		{
			Job job = std::move(queue_.front());
			queue_.pop_front();
			job();
		}

	private:
		std::deque<Job> queue_;
	};

	class ManualAsyncScheduler
	{
	public:
		using Job = InlineJob;

		void Submit(Job job) { blocking.Submit(std::move(job)); }

		ManualScheduler blocking;
	};

	// ---------------------------------------------------------------------------
	// Helper: build an AsyncOp<int> that returns a fixed value via an inline scheduler.
	// ---------------------------------------------------------------------------
	template <typename Executor>
	static AsyncOp<int> MakeIntOp(Executor& sched, int value)
	{
		return AsyncOp<int>(sched, [value] { return value; });
	}

	// ---------------------------------------------------------------------------
	// Helper: build an AsyncOp<void> that increments an atomic counter.
	// ---------------------------------------------------------------------------
	template <typename Executor>
	static AsyncOp<void> MakeVoidOp(Executor& sched, std::atomic<int>& counter)
	{
		return AsyncOp<void>(sched, [&counter] { counter.fetch_add(1, std::memory_order_relaxed); });
	}

	// ---------------------------------------------------------------------------
	// Test 1: single co_await of AsyncOp<int> completes without hang
	// ---------------------------------------------------------------------------
	TEST(AsyncOpTest, SingleIntOpCompletesInline)
	{
		InlineScheduler sched;

		auto task = [&]() -> Task<int> {
			int result = co_await MakeIntOp(sched, 42);
			co_return result;
		}();

		int value = task.SyncWait();
		EXPECT_EQ(value, 42);
	}

	// ---------------------------------------------------------------------------
	// Test 2: single co_await of AsyncOp<void> increments counter exactly once
	// ---------------------------------------------------------------------------
	TEST(AsyncOpTest, SingleVoidOpIncrementsCounterExactlyOnce)
	{
		InlineScheduler sched;
		std::atomic<int> counter{ 0 };

		auto task = [&]() -> Task<void> { co_await MakeVoidOp(sched, counter); }();

		task.SyncWait();
		EXPECT_EQ(counter.load(), 1);
	}

	// ---------------------------------------------------------------------------
	// Test 3: AsyncOp<int> propagates exceptions through co_await
	// ---------------------------------------------------------------------------
	TEST(AsyncOpTest, ExceptionPropagatesOnInt)
	{
		InlineScheduler sched;

		auto task = [&]() -> Task<int> {
			int result = co_await AsyncOp<int>(sched, [] -> int { throw std::runtime_error("test-error"); });
			co_return result;
		}();

		EXPECT_THROW(task.SyncWait(), std::runtime_error);
	}

	// ---------------------------------------------------------------------------
	// Test 4: AsyncOp<void> propagates exceptions through co_await
	// ---------------------------------------------------------------------------
	TEST(AsyncOpTest, ExceptionPropagatesOnVoid)
	{
		InlineScheduler sched;

		auto task = [&]() -> Task<void> { co_await AsyncOp<void>(sched, [] { throw std::runtime_error("void-test-error"); }); }();

		EXPECT_THROW(task.SyncWait(), std::runtime_error);
	}

	// ---------------------------------------------------------------------------
	// Test 5: AsyncOp<int> returns correct value for different inputs
	// ---------------------------------------------------------------------------
	TEST(AsyncOpTest, IntOpReturnsCorrectValue)
	{
		InlineScheduler sched;
		constexpr int kExpected = -7;

		auto task = [&]() -> Task<int> { co_return co_await MakeIntOp(sched, kExpected); }();

		EXPECT_EQ(task.SyncWait(), kExpected);
	}

	// ---------------------------------------------------------------------------
	// Test 6: Repeated regression — 10 000 iterations stress the worker-wins path.
	//
	// Under the OLD (broken) handshake, at least some iterations would race into
	// resume-before-suspend UB. The inline scheduler makes EVERY iteration hit the
	// worker-wins fast-path deterministically; any regression will reliably crash
	// or hang under ASan/LSan rather than being a flaky data race.
	// ---------------------------------------------------------------------------
	TEST(AsyncOpTest, RepeatedIntOpHandshakeNeverHangs)
	{
		constexpr int kIterations = 10'000;
		InlineScheduler sched;

		auto task = [&]() -> Task<int> {
			int sum = 0;
			for (int i = 0; i < kIterations; ++i)
			{
				sum += co_await MakeIntOp(sched, 1);
			}
			co_return sum;
		}();

		int result = task.SyncWait();
		EXPECT_EQ(result, kIterations);
	}

	// ---------------------------------------------------------------------------
	// Test 7: Repeated void op — counter must equal exactly kIterations
	// ---------------------------------------------------------------------------
	TEST(AsyncOpTest, RepeatedVoidOpIncrementsPrecisely)
	{
		constexpr int kIterations = 10'000;
		InlineScheduler sched;
		std::atomic<int> counter{ 0 };

		auto task = [&]() -> Task<void> {
			for (int i = 0; i < kIterations; ++i)
			{
				co_await MakeVoidOp(sched, counter);
			}
		}();

		task.SyncWait();
		EXPECT_EQ(counter.load(), kIterations);
	}

	// ---------------------------------------------------------------------------
	// Test 8: Multiple sequential AsyncOp<int> in one coroutine, verify each result
	// ---------------------------------------------------------------------------
	TEST(AsyncOpTest, MultipleSequentialOpsReturnDistinctValues)
	{
		InlineScheduler sched;

		auto task = [&]() -> Task<void> {
			int a = co_await MakeIntOp(sched, 10);
			int b = co_await MakeIntOp(sched, 20);
			int c = co_await MakeIntOp(sched, 30);
			EXPECT_EQ(a, 10);
			EXPECT_EQ(b, 20);
			EXPECT_EQ(c, 30);
		}();

		task.SyncWait();
	}

	// ---------------------------------------------------------------------------
	// Test 9: AsyncOp<std::string> — non-trivial return type moves correctly
	// ---------------------------------------------------------------------------
	TEST(AsyncOpTest, StringOpMovesResultCorrectly)
	{
		InlineScheduler sched;

		auto task = [&]() -> Task<std::string> {
			std::string result = co_await AsyncOp<std::string>(sched, [] { return std::string("hello-prism"); });
			co_return result;
		}();

		EXPECT_EQ(task.SyncWait(), "hello-prism");
	}

	// ---------------------------------------------------------------------------
	// Test 10: Mixed int and void ops in one coroutine — both paths work together
	// ---------------------------------------------------------------------------
	TEST(AsyncOpTest, MixedIntAndVoidOpsInSingleCoroutine)
	{
		InlineScheduler sched;
		std::atomic<int> side_effects{ 0 };

		auto task = [&]() -> Task<int> {
			co_await MakeVoidOp(sched, side_effects);
			int v = co_await MakeIntOp(sched, 7);
			co_await MakeVoidOp(sched, side_effects);
			co_return v;
		}();

		int result = task.SyncWait();
		EXPECT_EQ(result, 7);
		EXPECT_EQ(side_effects.load(), 2);
	}

	TEST(AsyncOpTest, BlockingWorkResumesCoroutineInline)
	{
		ManualAsyncScheduler sched;

		auto task = [&]() -> Task<int> {
			int result = co_await AsyncOp<int>(sched, [] { return 99; });
			co_return result;
		}();

		ASSERT_EQ(sched.blocking.Size(), 1u);
		sched.blocking.RunOne();

		EXPECT_TRUE(sched.blocking.Empty());

		auto result = task.SyncWaitFor(std::chrono::milliseconds(1));
		ASSERT_TRUE(result.has_value());
		EXPECT_EQ(result.value(), 99);
	}

	TEST(AsyncOpTest, ExplicitExecutorOwnsEarlyAndLateCompletion)
	{
		InlineScheduler immediate;
		ManualScheduler work, target;
		auto run = [&]() -> Task<int> {
			auto n = co_await AsyncOp<int>(immediate, [] { return 41; }).ResumeOn(target);
			co_await AsyncOp<void>(work, [] { }).ResumeOn(target);
			co_return n + 1;
		};
		auto task = run();
		ASSERT_EQ(target.Size(), 1u);
		EXPECT_TRUE(work.Empty());
		target.RunOne();
		ASSERT_EQ(work.Size(), 1u);
		EXPECT_TRUE(target.Empty());
		work.RunOne();
		ASSERT_EQ(target.Size(), 1u);
		target.RunOne();
		EXPECT_EQ(task.SyncWait(), 42);
		EXPECT_TRUE(target.Empty());
	}

	TEST(AsyncOpTest, RuntimeWorkReturnsToCpuByDefault)
	{
		CpuThreadPool cpu(2);
		AsyncRuntime runtime(cpu);
		auto check = [&]<class Executor>(Executor& work) -> Task<bool> {
			bool on_lane = co_await AsyncOp<bool>(work, [&work] { return work.IsCurrentWorker(); });
			co_return on_lane&& CpuThreadPool::Current() == &cpu && !runtime.IsCurrentWorker();
		};
		EXPECT_TRUE(check(runtime.BlockingIoExecutor()).SyncWait());
		EXPECT_TRUE(check(runtime.DbWriteExecutor()).SyncWait());
		EXPECT_TRUE(check(runtime.SerialFileExecutor()).SyncWait());
		EXPECT_TRUE(check(runtime.CompactionExecutor()).SyncWait());
	}

	TEST(AsyncOpTest, RecursiveDispatchYieldsEvenWithAnEmptyQueue)
	{
		ManualScheduler work;
		std::size_t depth = 0, peak = 0;
		// Pin one worker so the manual queue is always used on the same thread.
		std::binary_semaphore parked(0), release(0);
		CpuThreadPool cpu(2);
		cpu.Submit([&] {
			parked.release();
			release.acquire();
		});
		parked.acquire();

		auto chain = [&]() -> Task<int> {
			co_await AsyncOp<void>(work, [] { }).ResumeOn(cpu);
			++depth;
			peak = std::max(peak, depth);
			if (!work.Empty())
				work.RunOne();
			--depth;
			co_return 1;
		};
		std::vector<Task<int>> tasks;
		for (std::size_t i = 0; i < 3 * CpuThreadPool::kInlineBudget; ++i)
			tasks.push_back(chain());
		cpu.Submit([&] { work.RunOne(); });
		for (auto& task : tasks)
			EXPECT_EQ(task.SyncWait(), 1);
		EXPECT_LE(peak, CpuThreadPool::kInlineBudget + 1);
		release.release();
	}

} // namespace prism::tests
