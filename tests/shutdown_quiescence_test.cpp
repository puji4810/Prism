#include "../src/task_scope.h"
#include "../src/runtime_metrics.h"

#include "db_impl.h"

#include <atomic>
#include <filesystem>
#include <functional>
#include <gtest/gtest.h>
#include <memory>
#include <semaphore>
#include <string>
#include <thread>
#include <vector>

using namespace prism;
using namespace std::chrono_literals;

namespace
{
	class ShutdownQuiescenceTest: public ::testing::Test
	{
	protected:
		void SetUp() override
		{
#ifdef PRISM_RUNTIME_METRICS
			RuntimeMetrics::Instance().Reset();
#endif
		}
	};

	bool WaitUntil(const std::function<bool()>& condition, std::chrono::milliseconds timeout)
	{
		const auto deadline = std::chrono::steady_clock::now() + timeout;
		while (std::chrono::steady_clock::now() < deadline)
		{
			if (condition())
			{
				return true;
			}
			std::this_thread::sleep_for(5ms);
		}
		return condition();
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

TEST_F(ShutdownQuiescenceTest, ScopeDestructorWaitsForAllChildren)
{
	BlockingExecutor executor(2);
	std::binary_semaphore child_a_started(0);
	std::binary_semaphore child_b_started(0);
	std::counting_semaphore<2> release_children(0);
	std::binary_semaphore destroyed(0);
	std::atomic<bool> destroy_done{ false };

	auto scope = std::make_unique<TaskScope>(executor);
	scope->Submit([&](StopToken) {
		child_a_started.release();
		release_children.acquire();
	});
	scope->Submit([&](StopToken) {
		child_b_started.release();
		release_children.acquire();
	});

	ASSERT_TRUE(child_a_started.try_acquire_for(5s));
	ASSERT_TRUE(child_b_started.try_acquire_for(5s));

	std::thread destroy_thread([&] {
		scope.reset();
		destroy_done.store(true, std::memory_order_release);
		destroyed.release();
	});

	std::this_thread::yield();
	EXPECT_FALSE(destroy_done.load(std::memory_order_acquire));

	release_children.release();
	release_children.release();
	ASSERT_TRUE(destroyed.try_acquire_for(5s));
	destroy_thread.join();
	EXPECT_TRUE(destroy_done.load(std::memory_order_acquire));
}

TEST_F(ShutdownQuiescenceTest, ShutdownQuarantinesLateResultsAfterStop)
{
	BlockingExecutor executor;
	std::shared_ptr<OperationState<int>> state;
	std::binary_semaphore started(0);
	std::binary_semaphore allow_complete(0);
	std::atomic<int> applied{ 0 };

	{
		TaskScope scope(executor);
		state = scope.SubmitOperation(
		    [&](StopToken) {
			    started.release();
			    allow_complete.acquire();
			    return 7;
		    },
		    [&](int value) { applied.store(value, std::memory_order_release); });

		ASSERT_TRUE(started.try_acquire_for(5s));
		scope.RequestStop();
		allow_complete.release();
	}

	EXPECT_EQ(applied.load(std::memory_order_acquire), 0);
	EXPECT_TRUE(state->WasQuarantined());
#ifdef PRISM_RUNTIME_METRICS
	EXPECT_GE(RuntimeMetrics::Instance().late_completion_quarantined.load(std::memory_order_relaxed), 1u);
#endif
}

TEST_F(ShutdownQuiescenceTest, CompactionShutdownQuiescesCleanly)
{
	std::error_code ec;
	std::filesystem::remove_all("test_compaction_shutdown_quiesces_cleanly", ec);

	Options options;
	options.create_if_missing = true;
	options.write_buffer_size = 128;

	auto open = DBImpl::OpenInternal(options, "test_compaction_shutdown_quiesces_cleanly");
	ASSERT_TRUE(open.has_value()) << open.error().ToString();
	auto db = std::move(open.value());
	auto* impl = db.get();
	impl->TEST_HoldBackgroundCompaction(true);

	FillUntilImmutable(impl, "shutdown");
	ASSERT_TRUE(WaitUntil([impl] { return impl->TEST_BackgroundCompactionStartCount() >= 1; }, 5s));

	std::atomic<bool> destroyed{ false };
	std::thread destroy_thread([&] {
		db.reset();
		destroyed.store(true, std::memory_order_release);
	});

	ASSERT_TRUE(WaitUntil([&destroyed] { return destroyed.load(std::memory_order_acquire); }, 5s));
	destroy_thread.join();
#ifdef PRISM_RUNTIME_METRICS
	EXPECT_GE(RuntimeMetrics::Instance().shutdown_wait_count.load(std::memory_order_relaxed), 1u);
	EXPECT_GT(RuntimeMetrics::Instance().shutdown_wait_duration_us.load(std::memory_order_relaxed), 0u);
#endif

	std::filesystem::remove_all("test_compaction_shutdown_quiesces_cleanly", ec);
}

TEST_F(ShutdownQuiescenceTest, NoCompactionLeakAfterShutdown)
{
	std::error_code ec;
	std::filesystem::remove_all("test_no_compaction_leak_after_shutdown", ec);

	Options options;
	options.create_if_missing = true;
	options.write_buffer_size = 128;

	auto open = DBImpl::OpenInternal(options, "test_no_compaction_leak_after_shutdown");
	ASSERT_TRUE(open.has_value()) << open.error().ToString();
	auto db = std::move(open.value());
	auto* impl = db.get();
	impl->TEST_HoldBackgroundCompaction(true);

	FillUntilImmutable(impl, "leak");
	ASSERT_TRUE(WaitUntil([impl] { return impl->TEST_BackgroundCompactionStartCount() >= 1; }, 5s));
	ASSERT_TRUE(impl->TEST_HasInFlightCompaction());

	db.reset();
	open = DBImpl::OpenInternal(options, "test_no_compaction_leak_after_shutdown");
	ASSERT_TRUE(open.has_value()) << open.error().ToString();
	db = std::move(open.value());
	ASSERT_TRUE(db->Put("after", "shutdown").ok());
	auto value = db->Get("after");
	ASSERT_TRUE(value.has_value()) << value.error().ToString();
	EXPECT_EQ(value.value(), "shutdown");

	std::filesystem::remove_all("test_no_compaction_leak_after_shutdown", ec);
}

TEST_F(ShutdownQuiescenceTest, AdmissionClosesOnceAcrossConcurrentReleases)
{
	OperationScope<4> scope;
	auto last = scope.TryEnter(0);
	std::atomic<int> completed{ 0 };
	std::vector<std::jthread> workers;
	std::binary_semaphore go(0);
	for (size_t i = 0; i < 12; ++i)
	{
		workers.emplace_back([&, guard = scope.TryEnter(i % 4)]() mutable {
			go.acquire();
			go.release();
			guard.Reset();
		});
	}
	go.release();
	scope.CloseAdmission([&] { ++completed; });
	for (size_t i = 0; i < 4; ++i)
		EXPECT_FALSE(scope.TryEnter(i));
	workers.clear();
	EXPECT_EQ(completed.load(), 0);
	auto moved = std::move(last);
	EXPECT_FALSE(last);
	moved.Reset();
	EXPECT_EQ(completed.load(), 1);
}

TEST_F(ShutdownQuiescenceTest, ActiveIteratorLeavesDatabaseOpenAndSnapshotDoesNotBlockClose)
{
	const char* path = "test_close_handle";
	std::filesystem::remove_all(path);
	auto db = Database::Open(path);
	ASSERT_TRUE(db);
	ASSERT_TRUE(db->Put("key", "old").ok());
	ReadOptions options;
	options.snapshot_handle = db->CaptureSnapshot();
	auto iter = db->NewIterator(options);
	EXPECT_TRUE(db->Close().IsBusy());
	ASSERT_TRUE(db->Put("key", "new").ok());
	iter->SeekToFirst();
	ASSERT_TRUE(iter->Valid());
	EXPECT_EQ(iter->value().ToString(), "old");
	iter.reset();

	EXPECT_TRUE(db->Close().ok());
	EXPECT_TRUE(db->Close().ok());
	auto read = db->Get("key");
	ASSERT_FALSE(read);
	EXPECT_TRUE(read.error().IsShutdown());
	EXPECT_TRUE(db->Delete("key").IsShutdown());
	EXPECT_TRUE(db->Write(WriteBatch{ }).IsShutdown());
	EXPECT_TRUE(db->NewIterator({ })->status().IsShutdown());
	auto reopened = Database::Open(path);
	ASSERT_TRUE(reopened);
	EXPECT_EQ(reopened->Get("key").value(), "new");
	EXPECT_TRUE(reopened->Close().ok());
	std::filesystem::remove_all(path);
}

TEST_F(ShutdownQuiescenceTest, IteratorPinsEngineBeyondHandleLifetime)
{
	const char* path = "test_iterator_pin";
	std::filesystem::remove_all(path);
	std::unique_ptr<Iterator> iter;
	{
		auto db = Database::Open(path);
		ASSERT_TRUE(db);
		ASSERT_TRUE(db->Put("key", "value").ok());
		iter = db->NewIterator({ });
	}
	iter->SeekToFirst();
	ASSERT_TRUE(iter->Valid());
	EXPECT_EQ(iter->value().ToString(), "value");
	iter.reset();
	EXPECT_TRUE(Database::Open(path));
	std::filesystem::remove_all(path);
}

TEST_F(ShutdownQuiescenceTest, CloseWakesWriteWaitingForImmutableTable)
{
	const char* path = "test_close_waiting_writer";
	std::filesystem::remove_all(path);
	Options options;
	options.create_if_missing = true;
	options.write_buffer_size = 128;
	auto opened = DBImpl::OpenInternal(options, path);
	ASSERT_TRUE(opened);
	auto db = std::move(*opened);
	db->TEST_HoldBackgroundCompaction(true);
	FillUntilImmutable(db.get(), "waiting");
	ASSERT_TRUE(WaitUntil([&] { return db->TEST_BackgroundCompactionStartCount() > 0; }, 5s));
	Status result;
	std::jthread writer([&] { result = db->Put("blocked", "value"); });
	EXPECT_TRUE(WaitUntil([&] { return db->TEST_WriterParked(); }, 5s));
	EXPECT_TRUE(db->TEST_HasWriteDrain());
	EXPECT_TRUE(db->Close().ok());
	writer.join();
	EXPECT_TRUE(result.IsShutdown()) << result.ToString();
	std::filesystem::remove_all(path);
}
