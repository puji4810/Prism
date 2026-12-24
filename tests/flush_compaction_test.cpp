#include "db.h"
#include "async_runtime.h"
#include "comparator.h"
#include "db_impl.h"
#include "env.h"
#include "filename.h"
#include "flush_pacer.h"
#include "log_reader.h"
#include "write_batch_internal.h"
#include "write_coordinator.h"
#include "runtime_metrics.h"
#include "table/table_builder.h"

#include <atomic>
#include <chrono>
#include <cstdlib>
#include <deque>
#include <filesystem>
#include <functional>
#include <future>
#include <semaphore>
#include <gtest/gtest.h>
#include <shared_mutex>
#include <string>
#include <thread>

using namespace prism;

namespace
{
	class ControlledEnv final: public EnvWrapper
	{
	public:
		explicit ControlledEnv(Env* target)
		    : EnvWrapper(target)
		{
		}

		int SleepCalls() const { return sleep_calls_.load(std::memory_order_acquire); }

		void SleepForMicroseconds(int micros) override
		{
			if (micros == 1000)
			{
				sleep_calls_.fetch_add(1, std::memory_order_release);
			}
			target()->SleepForMicroseconds(micros);
		}

	private:
		std::atomic<int> sleep_calls_{ 0 };
	};

	void InstallL0FilesWithoutScheduling(DBImpl& db, int count)
	{
		Options table_options;
		InternalKeyComparator icmp(BytewiseComparator());
		table_options.comparator = &icmp;
		table_options.env = Env::Default();
		table_options.compression = CompressionType::kNoCompression;
		for (int i = 0; i < count; ++i)
		{
			const uint64_t number = db.TEST_NewFileNumber();
			const std::string filename = TableFileName(db.TEST_DBName(), number);
			auto writable = Env::Default()->NewWritableFile(filename);
			ASSERT_TRUE(writable.has_value()) << writable.error().ToString();

			TableBuilder builder(table_options, writable.value().get());
			const std::string user_key = "legacy_l0_" + std::to_string(i);
			builder.Add(InternalKey(user_key, 1, kTypeValue).Encode(), Slice("value"));
			ASSERT_TRUE(builder.Finish().ok());
			ASSERT_TRUE(writable.value()->Close().ok());
			ASSERT_TRUE(
			    db.TEST_AddFileToVersion(
			          0, number, builder.FileSize(), InternalKey(user_key, 1, kTypeValue), InternalKey(user_key, 1, kTypeValue))
			        .ok());
		}
	}

	bool WaitUntil(const std::function<bool()>& condition, std::chrono::milliseconds timeout)
	{
		const auto deadline = std::chrono::steady_clock::now() + timeout;
		while (std::chrono::steady_clock::now() < deadline)
		{
			if (condition())
			{
				return true;
			}
			std::this_thread::sleep_for(std::chrono::milliseconds(5));
		}
		return condition();
	}

	FileMetaData* MakeFileMeta(uint64_t number, uint64_t file_size, const std::string& smallest, const std::string& largest)
	{
		auto* file = new FileMetaData();
		file->number = number;
		file->file_size = file_size;
		file->smallest = InternalKey(smallest, 100, kTypeValue);
		file->largest = InternalKey(largest, 100, kTypeValue);
		return file;
	}
}

class FlushCompactionTest: public ::testing::Test
{
protected:
	void TearDown() override
	{
		std::error_code ec;
		std::filesystem::remove_all("test_flush_compaction", ec);
		std::filesystem::remove_all("test_flush_stall", ec);
		std::filesystem::remove_all("test_l0_slowdown", ec);
		std::filesystem::remove_all("test_l0_stop", ec);
		std::filesystem::remove_all("test_bg_error_stall", ec);
		std::filesystem::remove_all("test_single_flight", ec);
		std::filesystem::remove_all("test_obsolete_files", ec);
	}
};

TEST(FlushPacerTest, OnlyPacesWritesAheadOfThePredictedFlush)
{
	using namespace std::chrono_literals;
	FlushPacer pacer;
	const auto start = FlushPacer::Clock::time_point{ };
	pacer.Begin(start, 4096, 128);
	pacer.RecordGroup();
	EXPECT_EQ(pacer.Delay(start, 640, 1152), 0us); // No completed sample.
	pacer.Finish(start + 4ms);

	// Half the immutable bytes should take 2 ms. Exclude the empty arena
	// from occupancy. A half-full table targets 500 us of elapsed time.
	const auto next = start + 5ms;
	pacer.Begin(next, 2048, 128);
	pacer.RecordGroup();
	EXPECT_EQ(pacer.Delay(next, 320, 1152), 0us);
	EXPECT_EQ(pacer.Delay(next + 400us, 640, 1152), 100us);
	EXPECT_EQ(pacer.Delay(next + 400us, 896, 1152), 250us);
	EXPECT_EQ(pacer.Delay(next + 480us, 640, 1152), 0us);
	EXPECT_EQ(pacer.Delay(next + 500us, 640, 1152), 0us);
	EXPECT_EQ(pacer.Delay(next, 1153, 1152), 0us); // Hard rotation.
	EXPECT_EQ(pacer.Delay(next, 128, 128), 0us);
	pacer.Finish(next + 100ms);
	EXPECT_EQ(pacer.Delay(next + 100ms, 896, 1152), 0us);

	// One outlier can raise the estimate by at most 25%, to 2500 us.
	const auto last = next + 101ms;
	pacer.Begin(last, 2048, 128);
	pacer.RecordGroup();
	EXPECT_EQ(pacer.Delay(last + 525us, 640, 1152), 100us);
}

TEST(FlushPacerTest, SkipsTimersForSmallGroupsAndResetsHistoryOfGroupSize)
{
	using namespace std::chrono_literals;
	FlushPacer pacer;
	const auto start = FlushPacer::Clock::time_point{ };
	pacer.Begin(start, 4096, 0);
	pacer.Finish(start + 4ms);
	pacer.Begin(start + 4ms, 4096, 0);
	for (int i = 0; i < 100; ++i)
		pacer.RecordGroup();
	EXPECT_EQ(pacer.Delay(start + 4500us, 2048, 4096), 0us);
	pacer.Finish(start + 8ms);
	pacer.Begin(start + 8ms, 4096, 0);
	pacer.RecordGroup();
	EXPECT_EQ(pacer.Delay(start + 8500us, 2048, 4096), 250us);
}

#ifdef PRISM_RUNTIME_METRICS
TEST_F(FlushCompactionTest, PacingDelaysEachGroupAtMostOnceAndRespectsOptOut)
{
	using namespace std::chrono_literals;
	for (bool enabled : { true, false })
	{
		Options options;
		options.create_if_missing = true;
		options.enable_write_pacing = enabled;
		options.write_buffer_size = 64 * 1024;
		auto open = DBImpl::OpenInternal(options, enabled ? "test_flush_stall" : "test_flush_compaction");
		ASSERT_TRUE(open);
		auto& db = *open;
		auto& count = RuntimeMetrics::Instance().write_pacing_count;
		const auto before = count.load();
		// Hold the first flush long enough to simulate slow storage. A second
		// full table is ready to rotate as soon as the first flush completes.
		db->TEST_HoldBackgroundCompaction(true);
		const std::string full(options.write_buffer_size, 'x');
		ASSERT_TRUE(db->Put("first", full).ok());
		ASSERT_TRUE(db->Put("second", full).ok());
		ASSERT_TRUE(db->TEST_HasImmutableMemTable());
		std::this_thread::sleep_for(80ms);
		db->TEST_HoldBackgroundCompaction(false);
		ASSERT_TRUE(WaitUntil([&] { return !db->TEST_HasImmutableMemTable(); }, 2s));
		db->TEST_HoldBackgroundCompaction(true);
		ASSERT_TRUE(db->Put("third", std::string(48 * 1024, 'y')).ok());
		ASSERT_TRUE(db->TEST_HasImmutableMemTable());
		EXPECT_EQ(count.load(), before);
		EXPECT_TRUE(db->Put("paced", "committed").ok());
		EXPECT_EQ(count.load() - before, enabled ? 1u : 0u);
		EXPECT_EQ(db->Get("paced").value_or(""), "committed");
		db->TEST_HoldBackgroundCompaction(false);
	}
}
#endif

TEST_F(FlushCompactionTest, WriteRotatesMemtableAndSchedulesBackgroundFlush)
{
	ControlledEnv env(Env::Default());

	Options options;
	options.env = &env;
	options.create_if_missing = true;
	options.write_buffer_size = 128;

	auto open = DBImpl::OpenInternal(options, "test_flush_compaction");
	ASSERT_TRUE(open.has_value()) << open.error().ToString();
	auto db = std::move(open.value());
	auto* impl = db.get();
	impl->TEST_HoldBackgroundCompaction(true);

	for (int i = 0; i < 32; ++i)
	{
		ASSERT_TRUE(db->Put("k" + std::to_string(i), std::string(64, 'v')).ok());
		if (impl->TEST_HasImmutableMemTable())
		{
			break;
		}
	}

	EXPECT_TRUE(impl->TEST_HasImmutableMemTable());
	EXPECT_TRUE(WaitUntil([impl] { return impl->TEST_BackgroundCompactionStartCount() >= 1; }, std::chrono::milliseconds(2000)));

	impl->TEST_HoldBackgroundCompaction(false);
	EXPECT_TRUE(WaitUntil([impl] { return !impl->TEST_HasImmutableMemTable(); }, std::chrono::milliseconds(2000)));
}

namespace
{
	struct WalGate
	{
		std::atomic<bool> armed{ false };
		std::binary_semaphore entered{ 0 }, resume{ 0 };

		void Pause()
		{
			if (armed.exchange(false))
			{
				entered.release();
				resume.acquire();
			}
		}
	};

	class PausedLogEnv final: public EnvWrapper
	{
		class Log final: public WritableFile
		{
		public:
			Log(std::unique_ptr<WritableFile> file, WalGate& closing)
			    : file_(std::move(file))
			    , closing_(closing)
			{
			}

			Status Append(const Slice& data) override { return file_->Append(data); }
			Status Flush() override { return file_->Flush(); }
			Status Sync() override { return file_->Sync(); }
			Status Close() override
			{
				closing_.Pause();
				return file_->Close();
			}

		private:
			std::unique_ptr<WritableFile> file_;
			WalGate& closing_;
		};

	public:
		using EnvWrapper::EnvWrapper;
		WalGate opening, closing, preparing;
		std::atomic<int> log_opens{ 0 };
		bool fail_first_spare = false;
		std::string first_spare;

		Result<std::unique_ptr<WritableFile>> NewWritableFile(const std::string& path) override
		{
			if (!path.ends_with(".log"))
				return target()->NewWritableFile(path);
			const auto index = ++log_opens;
			if (index == 3 && fail_first_spare)
				return std::unexpected(Status::IOError("speculative open"));
			auto file = target()->NewWritableFile(path);
			if (!file)
				return file;
			if (index == 3)
			{
				first_spare = path;
				preparing.Pause();
			}
			opening.Pause();
			return std::make_unique<Log>(std::move(*file), closing);
		}
	};
}

TEST_F(FlushCompactionTest, SlowWalRotationDoesNotOccupySharedWriteExecutor)
{
	using namespace std::chrono_literals;
	PausedLogEnv env(Env::Default());
	CpuThreadPool cpu(2);
	AsyncRuntime runtime(cpu);
	Options options;
	options.create_if_missing = true;
	options.env = &env;
	options.write_buffer_size = 8192;
	auto db = DBImpl::OpenInternal(options, "test_flush_stall", &runtime);
	ASSERT_TRUE(db);
	auto peer = DBImpl::OpenInternal(options, "test_flush_compaction", &runtime);
	ASSERT_TRUE(peer);
	const std::string before(16384, 'v');
	ASSERT_TRUE((*db)->Put("key", before).ok());
	(*db)->TEST_HoldBackgroundCompaction(true);
	env.opening.armed = true;
	env.closing.armed = true;
	auto writer = std::async(std::launch::async, [&] { return (*db)->Put("key", "after"); });
	auto inspect = [&] {
		auto snapshot = (*db)->CaptureSnapshot();
		(*db)->TEST_RemoveObsoleteFiles();
		int logs = 0;
		for (auto& entry : std::filesystem::directory_iterator("test_flush_stall"))
			logs += entry.path().extension() == ".log";
		EXPECT_EQ(logs, 2);
		EXPECT_FALSE((*db)->TEST_HasImmutableMemTable());
		return snapshot;
	};

	EXPECT_TRUE(env.opening.entered.try_acquire_for(2s));
	auto opening = std::async(std::launch::async, inspect);
	auto other = std::async(std::launch::async, [&] { return (*peer)->Put("peer", "ok"); });
	EXPECT_EQ(opening.wait_for(2s), std::future_status::ready);
	EXPECT_EQ(other.wait_for(2s), std::future_status::ready);
	env.opening.resume.release();
	EXPECT_TRUE(env.closing.entered.try_acquire_for(2s));
	auto closing = std::async(std::launch::async, inspect);
	EXPECT_EQ(closing.wait_for(2s), std::future_status::ready);
	env.closing.resume.release();
	EXPECT_TRUE(writer.get().ok());
	EXPECT_TRUE(other.get().ok());
	(*db)->TEST_HoldBackgroundCompaction(false);
	for (auto snapshot : { opening.get(), closing.get() })
	{
		ReadOptions read;
		read.snapshot_handle = snapshot;
		auto old = (*db)->Get(read, "key");
		ASSERT_TRUE(old);
		EXPECT_EQ(*old, before);
	}
	auto latest = (*db)->Get("key");
	ASSERT_TRUE(latest);
	EXPECT_EQ(*latest, "after");
}

TEST_F(FlushCompactionTest, CloseDrainsRotationWithoutReservingTheWaitingWrite)
{
	using namespace std::chrono_literals;
	PausedLogEnv env(Env::Default());
	Options options;
	options.create_if_missing = true;
	options.env = &env;
	options.write_buffer_size = 8192;
	auto db = DBImpl::OpenInternal(options, "test_flush_stall");
	ASSERT_TRUE(db);
	const std::string before(16384, 'x');
	ASSERT_TRUE((*db)->Put("key", before).ok());

	env.closing.armed = true;
	auto writer = std::async(std::launch::async, [&] { return (*db)->Put("key", "uncommitted"); });
	EXPECT_TRUE(env.closing.entered.try_acquire_for(2s));
	auto close = std::async(std::launch::async, [&] { return (*db)->Close(); });
	EXPECT_TRUE(WaitUntil(
	    [&] {
		    auto read = (*db)->Get("key");
		    return !read && read.error().IsShutdown();
	    },
	    2s));
	EXPECT_EQ(close.wait_for(0s), std::future_status::timeout);
	env.closing.resume.release();
	EXPECT_TRUE(writer.get().IsShutdown());
	EXPECT_TRUE(close.get().ok());

	auto reopened = DBImpl::OpenInternal(options, "test_flush_stall");
	ASSERT_TRUE(reopened);
	auto value = (*reopened)->Get("key");
	ASSERT_TRUE(value);
	EXPECT_EQ(*value, before);
}

TEST_F(FlushCompactionTest, RotationRechecksBackgroundErrorBeforePublication)
{
	using namespace std::chrono_literals;
	PausedLogEnv env(Env::Default());
	Options options;
	options.create_if_missing = true;
	options.env = &env;
	options.write_buffer_size = 8192;
	auto db = DBImpl::OpenInternal(options, "test_flush_stall");
	ASSERT_TRUE(db);
	ASSERT_TRUE((*db)->Put("seed", std::string(16384, 'x')).ok());
	env.opening.armed = true;
	auto writer = std::async(std::launch::async, [&] { return (*db)->Put("blocked", "value"); });
	EXPECT_TRUE(env.opening.entered.try_acquire_for(2s));
	auto error = std::async(std::launch::async, [&] { (*db)->TEST_SetBackgroundError(Status::IOError("compaction")); });
	EXPECT_EQ(error.wait_for(2s), std::future_status::ready);
	env.opening.resume.release();
	error.get();
	EXPECT_TRUE(writer.get().IsIOError());
	EXPECT_FALSE((*db)->TEST_HasImmutableMemTable());
	EXPECT_FALSE((*db)->Get("blocked"));
}

TEST_F(FlushCompactionTest, PendingSpareParksOnlyTheNextRotationAndIsAdopted)
{
	using namespace std::chrono_literals;
	PausedLogEnv env(Env::Default());
	CpuThreadPool cpu(2);
	AsyncRuntime runtime(cpu, { .blocking_io_threads = 1 });
	Options options;
	options.create_if_missing = true;
	options.env = &env;
	options.write_buffer_size = 8192;
	auto db = DBImpl::OpenInternal(options, "test_flush_stall", &runtime);
	ASSERT_TRUE(db);
	const std::string large(16384, 's');
	ASSERT_TRUE((*db)->Put("first", large).ok());
	EXPECT_EQ(env.log_opens.load(), 1);

	// The same single I/O worker is used for the fallback WAL append.
	env.preparing.armed = true;
	auto trigger = std::async(std::launch::async, [&] { return (*db)->Put("second", large); });
	EXPECT_TRUE(env.preparing.entered.try_acquire_for(3s));
	EXPECT_EQ(trigger.wait_for(2s), std::future_status::ready);
	EXPECT_TRUE(WaitUntil([&] { return !(*db)->TEST_HasImmutableMemTable(); }, 3s));
	auto next = std::async(std::launch::async, [&] { return (*db)->Put("third", "value"); });
	EXPECT_TRUE(WaitUntil([&] { return (*db)->TEST_WriterParked(); }, 2s));
	std::binary_semaphore tick(0);
	runtime.DbWriteExecutor().Submit([&] { tick.release(); });
	EXPECT_TRUE(tick.try_acquire_for(2s));
	EXPECT_EQ(env.log_opens.load(), 3);
	(*db)->TEST_RemoveObsoleteFiles();
	env.preparing.resume.release();
	ASSERT_TRUE(trigger.get().ok());
	ASSERT_TRUE(next.get().ok());
	EXPECT_TRUE((*db)->Close().ok());
	ASSERT_TRUE(std::filesystem::exists(env.first_spare));
	EXPECT_GT(std::filesystem::file_size(env.first_spare), 0u);

	auto recovered = DBImpl::OpenInternal(options, "test_flush_stall", &runtime);
	ASSERT_TRUE(recovered);
	auto value = (*recovered)->Get("third");
	ASSERT_TRUE(value);
	EXPECT_EQ(*value, "value");
}

TEST_F(FlushCompactionTest, FailedSpareOpenFallsBackToForegroundRotation)
{
	using namespace std::chrono_literals;
	PausedLogEnv env(Env::Default());
	env.fail_first_spare = true;
	Options options;
	options.create_if_missing = true;
	options.env = &env;
	options.write_buffer_size = 8192;
	auto db = DBImpl::OpenInternal(options, "test_flush_stall");
	ASSERT_TRUE(db);
	const std::string large(16384, 's');
	ASSERT_TRUE((*db)->Put("first", large).ok());
	ASSERT_TRUE((*db)->Put("second", large).ok());
	ASSERT_TRUE(WaitUntil([&] { return env.log_opens.load() == 3; }, 2s));
	ASSERT_TRUE((*db)->Put("third", "fallback").ok());
	EXPECT_GE(env.log_opens.load(), 4);
	ASSERT_TRUE((*db)->Close().ok());
	auto recovered = DBImpl::OpenInternal(options, "test_flush_stall");
	ASSERT_TRUE(recovered);
	auto value = (*recovered)->Get("third");
	ASSERT_TRUE(value);
	EXPECT_EQ(*value, "fallback");
}

TEST_F(FlushCompactionTest, CloseDrainsSpareCreationAndRemovesUnusedFile)
{
	using namespace std::chrono_literals;
	PausedLogEnv env(Env::Default());
	Options options;
	options.create_if_missing = true;
	options.env = &env;
	options.write_buffer_size = 8192;
	auto db = DBImpl::OpenInternal(options, "test_flush_stall");
	ASSERT_TRUE(db);
	ASSERT_TRUE((*db)->Put("first", std::string(16384, 'x')).ok());
	env.preparing.armed = true;
	ASSERT_TRUE((*db)->Put("second", "live").ok());
	EXPECT_TRUE(env.preparing.entered.try_acquire_for(2s));
	auto close = std::async(std::launch::async, [&] { return (*db)->Close(); });
	EXPECT_TRUE(WaitUntil(
	    [&] {
		    auto result = (*db)->Get("second");
		    return !result && result.error().IsShutdown();
	    },
	    2s));
	EXPECT_EQ(close.wait_for(0s), std::future_status::timeout);
	env.preparing.resume.release();
	ASSERT_TRUE(close.get().ok());
	ASSERT_FALSE(env.first_spare.empty());
	EXPECT_FALSE(std::filesystem::exists(env.first_spare));

	// A crash can leave an unused empty file above the recovery boundary.
	auto orphan = Env::Default()->NewWritableFile(env.first_spare);
	ASSERT_TRUE(orphan);
	ASSERT_TRUE((*orphan)->Close().ok());
	auto recovered = DBImpl::OpenInternal(options, "test_flush_stall");
	ASSERT_TRUE(recovered);
	auto value = (*recovered)->Get("second");
	ASSERT_TRUE(value);
	EXPECT_EQ(*value, "live");
	EXPECT_TRUE((*recovered)->Put("later", "ok").ok());
}

TEST_F(FlushCompactionTest, CloseDuringHeldFlushRecoversOnlyAcknowledgedWritesAcrossBothLogs)
{
	using namespace std::chrono_literals;
	Options options;
	options.create_if_missing = true;
	options.write_buffer_size = 8192;
	options.max_queued_write_bytes = 32768;
	auto db = DBImpl::OpenInternal(options, "test_flush_stall");
	ASSERT_TRUE(db);
	(*db)->TEST_HoldBackgroundCompaction(true);
	const std::string large(16384, 'x');
	ASSERT_TRUE((*db)->Put("first", large).ok());
	ASSERT_TRUE((*db)->Put("key", "before").ok());
	ASSERT_TRUE((*db)->TEST_HasImmutableMemTable());

	auto fill = std::async(std::launch::async, [&] { return (*db)->Put("key", "after").ok() && (*db)->Put("second", large).ok(); });
	if (fill.wait_for(2s) != std::future_status::ready)
	{
		(*db)->TEST_HoldBackgroundCompaction(false);
		FAIL() << "New mutable table stalled during flush";
	}
	ASSERT_TRUE(fill.get());
	auto parked = std::async(std::launch::async, [&] { return (*db)->Put("parked", "v"); });
	EXPECT_TRUE(WaitUntil([&] { return (*db)->TEST_WriterParked(); }, 2s));
	auto rejected = std::async(std::launch::async, [&] { return (*db)->Put("busy", std::string(32769, 'x')); });
	EXPECT_EQ(rejected.wait_for(2s), std::future_status::ready);
	EXPECT_TRUE((*db)->Close().ok());
	EXPECT_TRUE(parked.get().IsShutdown());
	EXPECT_TRUE(rejected.get().IsBusy());

	auto reopened = DBImpl::OpenInternal(options, "test_flush_stall");
	ASSERT_TRUE(reopened);
	EXPECT_EQ((*reopened)->Get("first").value_or(""), large);
	EXPECT_EQ((*reopened)->Get("key").value_or(""), "after");
	EXPECT_EQ((*reopened)->Get("second").value_or(""), large);
	for (const auto* key : { "parked", "busy" })
	{
		auto result = (*reopened)->Get(key);
		ASSERT_FALSE(result);
		EXPECT_TRUE(result.error().IsNotFound());
	}
}

TEST_F(FlushCompactionTest, FullMutableWaitsForPreviousFlushWithoutBlockingPeer)
{
	ControlledEnv env(Env::Default());

	Options options;
	options.env = &env;
	options.create_if_missing = true;
	options.write_buffer_size = 128;

	CpuThreadPool cpu(2);
	AsyncRuntime runtime(cpu);
	auto peer = DBImpl::OpenInternal(options, "test_flush_compaction", &runtime);
	ASSERT_TRUE(peer);
	auto open = DBImpl::OpenInternal(options, "test_flush_stall", &runtime);
	ASSERT_TRUE(open.has_value()) << open.error().ToString();
	auto db = std::move(open.value());
	auto* impl = db.get();
	impl->TEST_HoldBackgroundCompaction(true);

	for (int i = 0; i < 32; ++i)
	{
		ASSERT_TRUE(db->Put("seed" + std::to_string(i), std::string(64, 'x')).ok());
		if (impl->TEST_HasImmutableMemTable())
		{
			break;
		}
	}
	ASSERT_TRUE(impl->TEST_HasImmutableMemTable());
	ASSERT_TRUE(WaitUntil([impl] { return impl->TEST_BackgroundCompactionStartCount() >= 1; }, std::chrono::milliseconds(2000)));

	std::atomic<bool> writer_done{ false };
	Status writer_status;
	std::thread writer([&] {
		writer_status = db->Put("blocked", "value");
		writer_done.store(true, std::memory_order_release);
	});

	EXPECT_TRUE(WaitUntil([impl] { return impl->TEST_WriterParked(); }, std::chrono::seconds(2)));
	for (int i = 0; i < 4; ++i)
		impl->TEST_SignalBackgroundWorkFinished();

	// An unrelated DB sharing this exact write executor must still commit.
	auto other = std::async(std::launch::async, [&] { return (*peer)->Put("peer", "ok"); });
	EXPECT_EQ(other.wait_for(std::chrono::seconds(2)), std::future_status::ready);
	EXPECT_TRUE(impl->TEST_WriterParked());
	EXPECT_FALSE(writer_done.load(std::memory_order_acquire));

	impl->TEST_HoldBackgroundCompaction(false);
	EXPECT_TRUE(other.get().ok());
	writer.join();
	EXPECT_TRUE(writer_status.ok()) << writer_status.ToString();
}

namespace prism
{
	struct WriteGroupTestAccess
	{
		// Run the initial drain and all later arrivals in one serial job.
		// No wall-clock race against the 1 ms timer, even under sanitizers.
		static void Submit(DBImpl& db, std::deque<WriteRequestState>& requests, std::promise<Status>* close = nullptr)
		{
			db.runtime_->DbWriteExecutor().Submit([&db, &requests, close] {
				auto& writer = *db.write_coordinator_;
				{
					std::lock_guard lock(writer.mutex_);
					writer.drain_ = db.operations_.TryEnter(DBImpl::kWriteSlot);
				}
				writer.Enqueue(&requests.front());
				writer.Drain();
				for (std::size_t i = 1; i < requests.size(); ++i)
					writer.Enqueue(&requests[i]);
				if (close)
				{
					auto result = db.StartClose([close](Status s) { close->set_value(std::move(s)); });
					if (result)
						close->set_value(std::move(*result));
				}
			});
		}
	};
}

namespace
{
	struct DelayedWrites
	{
		std::deque<WriteRequestState::BlockingWait> waits;
		std::deque<WriteRequestState> requests;

		void Add(const std::string& value, bool sync = false)
		{
			WriteOptions options;
			options.sync = sync;
			requests.emplace_back(options, WriteBatchInternal::SinglePut("k", value), &waits.emplace_back());
		}

		void Wait()
		{
			for (auto& request : requests)
				request.WaitBlocking();
		}
	};

	std::vector<int> WalGroupSizes(const std::string& path)
	{
		std::vector<int> counts;
		for (auto& entry : std::filesystem::directory_iterator(path))
		{
			if (entry.path().extension() != ".log")
				continue;
			auto file = Env::Default()->NewSequentialFile(entry.path().string());
			if (!file)
			{
				ADD_FAILURE() << file.error().ToString();
				continue;
			}
			log::Reader reader(file->get(), nullptr, true, 0);
			Slice record;
			std::string scratch;
			while (reader.ReadRecord(&record, &scratch))
			{
				WriteBatch batch;
				WriteBatchInternal::SetContents(&batch, record);
				counts.push_back(WriteBatchInternal::Count(&batch));
			}
			EXPECT_TRUE(reader.status().ok());
		}
		return counts;
	}
}

TEST_F(FlushCompactionTest, SlowdownRefillRespectsEncodedBytesAndSyncBoundaries)
{
	Options options;
	options.create_if_missing = true;
	auto db = DBImpl::OpenInternal(options, "test_l0_slowdown");
	ASSERT_TRUE(db);
	InstallL0FilesWithoutScheduling(**db, config::kL0_SlowdownWritesTrigger);
	DelayedWrites writes;
	writes.Add(std::string(2031, 'a'));
	writes.Add(std::string(2031, 'b'));
	ASSERT_EQ(writes.requests[0].batch.ApproximateSize(), 2048u);
	writes.Add("stay queued");
	writes.Add("sync", true);
	for (int i = 0; i < 11; ++i)
		writes.Add("more");
	writes.Add("last");
	WriteGroupTestAccess::Submit(**db, writes.requests);
	writes.Wait();
	for (const auto& request : writes.requests)
		EXPECT_TRUE(request.status.ok());
	EXPECT_EQ((*db)->Get("k").value_or(""), "last");
	ASSERT_TRUE((*db)->Close().ok());
	EXPECT_EQ(WalGroupSizes("test_l0_slowdown"), (std::vector<int>{ 2, 1, 1, 12 }));
}

TEST_F(FlushCompactionTest, SlowdownRefillNeverSkipsAnIncompatibleOrOversizedHead)
{
	for (bool sync : { false, true })
	{
		const char* path = sync ? "test_l0_slowdown" : "test_flush_stall";
		Options options;
		options.create_if_missing = true;
		auto db = DBImpl::OpenInternal(options, path);
		ASSERT_TRUE(db);
		InstallL0FilesWithoutScheduling(**db, config::kL0_SlowdownWritesTrigger);
		DelayedWrites writes;
		writes.Add("first");
		writes.Add(sync ? "sync" : std::string(4096, 'x'), sync);
		for (int i = 0; i < 13; ++i)
			writes.Add("more");
		writes.Add("last");
		WriteGroupTestAccess::Submit(**db, writes.requests);
		writes.Wait();
		for (const auto& request : writes.requests)
			EXPECT_TRUE(request.status.ok());
		EXPECT_EQ((*db)->Get("k").value_or(""), "last");
		ASSERT_TRUE((*db)->Close().ok());
		const std::vector<int> expected = sync ? std::vector<int>{ 1, 1, 14 } : std::vector<int>{ 1, 15 };
		EXPECT_EQ(WalGroupSizes(path), expected);
	}
}

TEST_F(FlushCompactionTest, SlowdownRefillLeavesLightBacklogsAlone)
{
	Options options;
	options.create_if_missing = true;
	auto db = DBImpl::OpenInternal(options, "test_l0_slowdown");
	ASSERT_TRUE(db);
	InstallL0FilesWithoutScheduling(**db, config::kL0_SlowdownWritesTrigger);
	DelayedWrites writes;
	for (int i = 0; i < 15; ++i)
		writes.Add("small");
	WriteGroupTestAccess::Submit(**db, writes.requests);
	writes.Wait();
	for (const auto& request : writes.requests)
		EXPECT_TRUE(request.status.ok());
	ASSERT_TRUE((*db)->Close().ok());
	EXPECT_EQ(WalGroupSizes("test_l0_slowdown"), (std::vector<int>{ 1, 14 }));
}

TEST_F(FlushCompactionTest, SlowdownRefillRespectsRequestLimitAndQueueBackpressure)
{
	Options options;
	options.create_if_missing = true;
	options.max_queued_writes = 128;
	auto db = DBImpl::OpenInternal(options, "test_l0_slowdown");
	ASSERT_TRUE(db);
	InstallL0FilesWithoutScheduling(**db, config::kL0_SlowdownWritesTrigger);
	DelayedWrites writes;
	for (int i = 0; i < 130; ++i)
		writes.Add(std::to_string(i));
	WriteGroupTestAccess::Submit(**db, writes.requests);
	writes.Wait();
	for (int i = 0; i < 129; ++i)
		EXPECT_TRUE(writes.requests[i].status.ok());
	EXPECT_TRUE(writes.requests.back().status.IsBusy());
	EXPECT_EQ((*db)->Get("k").value_or(""), "128");
	ASSERT_TRUE((*db)->Close().ok());
	EXPECT_EQ(WalGroupSizes("test_l0_slowdown"), (std::vector<int>{ 128, 1 }));
}

TEST_F(FlushCompactionTest, CloseDuringSlowdownRejectsLeaderAndQueuedFollowers)
{
	Options options;
	options.create_if_missing = true;
	auto db = DBImpl::OpenInternal(options, "test_l0_slowdown");
	ASSERT_TRUE(db);
	InstallL0FilesWithoutScheduling(**db, config::kL0_SlowdownWritesTrigger);
	DelayedWrites writes;
	writes.Add("first");
	for (int i = 0; i < 15; ++i)
		writes.Add("queued");
	std::promise<Status> closed;
	WriteGroupTestAccess::Submit(**db, writes.requests, &closed);
	writes.Wait();
	EXPECT_TRUE(closed.get_future().get().ok());
	for (const auto& request : writes.requests)
		EXPECT_TRUE(request.status.IsShutdown());
	EXPECT_TRUE(WalGroupSizes("test_l0_slowdown").empty());
}

TEST_F(FlushCompactionTest, LevelZeroPressureTriggersStallPolicy)
{
	{
		ControlledEnv env(Env::Default());

		Options options;
		options.env = &env;
		options.create_if_missing = true;

		auto open = DBImpl::OpenInternal(options, "test_l0_slowdown");
		ASSERT_TRUE(open.has_value()) << open.error().ToString();
		auto db = std::move(open.value());
		// Inject pressure after Open so startup compaction cannot race these
		// stall-policy assertions. This test deliberately leaves work unscheduled.
		InstallL0FilesWithoutScheduling(*db, config::kL0_SlowdownWritesTrigger);

		const auto start = std::chrono::steady_clock::now();
		Status s = db->Put("slow", "path");
		EXPECT_TRUE(s.ok()) << s.ToString();
		EXPECT_GE(std::chrono::steady_clock::now() - start, std::chrono::milliseconds(1));
		EXPECT_EQ(env.SleepCalls(), 0);
	}

	{
		ControlledEnv env(Env::Default());

		Options options;
		options.env = &env;
		options.create_if_missing = true;

		CpuThreadPool cpu(2);
		AsyncRuntime runtime(cpu);
		auto open = DBImpl::OpenInternal(options, "test_l0_stop", &runtime);
		ASSERT_TRUE(open.has_value()) << open.error().ToString();
		auto db = std::move(open.value());
		auto* impl = db.get();
		InstallL0FilesWithoutScheduling(*db, config::kL0_StopWritesTrigger);

		std::atomic<bool> writer_done{ false };
		Status writer_status;
		std::thread writer([&] {
			writer_status = db->Put("stop", "write");
			writer_done.store(true, std::memory_order_release);
		});

		EXPECT_TRUE(WaitUntil([impl] { return impl->TEST_WriterParked(); }, std::chrono::seconds(2)));
		std::promise<void> tick;
		runtime.DbWriteExecutor().Submit([&] { tick.set_value(); });
		EXPECT_EQ(tick.get_future().wait_for(std::chrono::seconds(2)), std::future_status::ready);
		EXPECT_FALSE(writer_done.load(std::memory_order_acquire));

		impl->TEST_SetBackgroundError(Status::IOError("forced stop-unblock"));
		writer.join();
		EXPECT_TRUE(writer_status.IsIOError());
	}
}

TEST_F(FlushCompactionTest, VersionEditInstallsLevelZeroTable)
{
	const std::string dbname = "test_flush_compaction";
	std::filesystem::create_directories(dbname);

	Options options;
	InternalKeyComparator icmp(BytewiseComparator());
	VersionSet vset(dbname, &options, nullptr, &icmp);

	const int l0_before = static_cast<int>(vset.current()->files(0).size());
	VersionEdit edit;
	edit.AddFile(0, 7, 4096, InternalKey("a", 100, kTypeValue), InternalKey("z", 100, kTypeValue));

	std::shared_mutex mu;
	mu.lock();
	ASSERT_TRUE(vset.LogAndApply(&edit, &mu).ok());
	mu.unlock();

	EXPECT_GT(static_cast<int>(vset.current()->files(0).size()), l0_before);
}

TEST_F(FlushCompactionTest, StandaloneFlushChoosesDeepestSafeLevelAndPreservesSnapshots)
{
	Options options;
	options.create_if_missing = true;
	options.write_buffer_size = 8192;
	auto db = DBImpl::OpenInternal(options, "test_flush_compaction");
	ASSERT_TRUE(db);
	auto& impl = **db;
	const std::string first(16384, 'a'), second(16384, 'b'), third(16384, 'c');
	auto drained = [&] {
		return WaitUntil([&] { return !impl.TEST_HasInFlightCompaction() && !impl.TEST_HasImmutableMemTable(); }, std::chrono::seconds(5));
	};

	// Each write makes the previous table immutable. The same key in L2
	// limits the next flush to L1, then its L1 copy forces L0.
	ASSERT_TRUE(impl.Put("key", first).ok());
	ReadOptions oldest;
	oldest.snapshot_handle = impl.CaptureSnapshot();
	ASSERT_TRUE(impl.Put("key", second).ok());
	ASSERT_TRUE(drained());
	EXPECT_EQ(impl.TEST_NumLevelFiles(2), 1);
	ReadOptions middle;
	middle.snapshot_handle = impl.CaptureSnapshot();
	ASSERT_TRUE(impl.Put("key", third).ok());
	ASSERT_TRUE(drained());
	EXPECT_EQ(impl.TEST_NumLevelFiles(1), 1);
	ASSERT_TRUE(impl.Delete("key").ok());
	ASSERT_TRUE(drained());
	EXPECT_EQ(impl.TEST_NumLevelFiles(0), 1);
	// Flush the tombstone itself. It overlaps all three previous tables.
	ASSERT_TRUE(impl.Put("pad", third).ok());
	ASSERT_TRUE(impl.Put("tail", "ok").ok());
	ASSERT_TRUE(drained());
	EXPECT_EQ(impl.TEST_NumLevelFiles(0), 2);
	EXPECT_EQ(impl.Get(oldest, "key").value_or(""), first);
	EXPECT_EQ(impl.Get(middle, "key").value_or(""), second);
	auto deleted = impl.Get("key");
	ASSERT_FALSE(deleted);
	EXPECT_TRUE(deleted.error().IsNotFound());

	ASSERT_TRUE(impl.Close().ok());
	auto reopened = DBImpl::OpenInternal(options, "test_flush_compaction");
	ASSERT_TRUE(reopened);
	EXPECT_EQ((*reopened)->TEST_NumLevelFiles(2), 1);
	EXPECT_EQ((*reopened)->TEST_NumLevelFiles(1), 1);
	deleted = (*reopened)->Get("key");
	ASSERT_FALSE(deleted);
	EXPECT_TRUE(deleted.error().IsNotFound());
	EXPECT_EQ((*reopened)->Get("pad").value_or(""), third);
	EXPECT_EQ((*reopened)->Get("tail").value_or(""), "ok");
}

#if GTEST_HAS_DEATH_TEST
TEST_F(FlushCompactionTest, RecoversInstalledL2AndActiveWalAfterProcessExit)
{
	Options options;
	options.create_if_missing = true;
	options.write_buffer_size = 8192;
	const std::string large(16384, 'v');
	GTEST_FLAG_SET(death_test_style, "threadsafe");
	ASSERT_EXIT(
	    {
		    auto db = DBImpl::OpenInternal(options, "test_flush_compaction");
		    WriteOptions write;
		    write.sync = true;
		    if (!db || !(*db)->Put(write, "seed", large).ok() || !(*db)->Put(write, "tail", "wal").ok())
			    std::_Exit(1);
		    if (!WaitUntil(
		            [&] { return !(*db)->TEST_HasInFlightCompaction() && (*db)->TEST_NumLevelFiles(2) == 1; }, std::chrono::seconds(5)))
			    std::_Exit(2);
		    // Bypass Close and all destructors after the MANIFEST install.
		    std::_Exit(0);
	    },
	    ::testing::ExitedWithCode(0), "");

	options.create_if_missing = false;
	auto recovered = DBImpl::OpenInternal(options, "test_flush_compaction");
	ASSERT_TRUE(recovered);
	EXPECT_EQ((*recovered)->TEST_NumLevelFiles(2), 1);
	EXPECT_EQ((*recovered)->Get("seed").value_or(""), large);
	EXPECT_EQ((*recovered)->Get("tail").value_or(""), "wal");
}
#endif

TEST_F(FlushCompactionTest, PlacementLimitsGrandparentOverlapUsingConfiguredFileSize)
{
	Options options;
	options.max_file_size = 1024;
	InternalKeyComparator cmp(BytewiseComparator());
	VersionSet versions(&options, cmp);
	auto* v = versions.current();
	v->AddFile(2, MakeFileMeta(1, 10241, "a", "b"));
	v->AddFile(3, MakeFileMeta(2, 5120, "m", "n"));
	v->AddFile(3, MakeFileMeta(3, 5121, "p", "q"));
	EXPECT_EQ(v->PickLevelForMemTableOutput("a", "b"), 0);
	EXPECT_EQ(v->PickLevelForMemTableOutput("m", "q"), 1);
	EXPECT_EQ(v->PickLevelForMemTableOutput("m", "n"), 2);
}

TEST_F(FlushCompactionTest, PickLevelForMemTableOutputStopsAtConfiguredMaxLevel)
{
	Options options;
	InternalKeyComparator icmp(BytewiseComparator());
	VersionSet vset(&options, icmp);

	Version* v = vset.NewVersion();
	v->Ref();
	v->AddFile(4, MakeFileMeta(101, 1024, "m", "n"));

	EXPECT_EQ(v->PickLevelForMemTableOutput("a", "b"), config::kMaxMemCompactLevel);

	v->Unref();
}

TEST_F(FlushCompactionTest, EmptyMemtableDoesNotAddManifestFileEntry)
{
	Options options;
	options.create_if_missing = true;

	auto open = DBImpl::OpenInternal(options, "test_flush_compaction");
	ASSERT_TRUE(open.has_value()) << open.error().ToString();
	auto db = std::move(open.value());
	auto* impl = db.get();

	EXPECT_FALSE(impl->TEST_HasImmutableMemTable());
	const int l0_before = impl->TEST_NumLevelFiles(0);
	impl->TEST_SignalBackgroundWorkFinished();
	std::this_thread::sleep_for(std::chrono::milliseconds(20));
	EXPECT_EQ(impl->TEST_NumLevelFiles(0), l0_before);

	int table_files = 0;
	for (const auto& entry : std::filesystem::directory_iterator("test_flush_compaction"))
	{
		uint64_t number = 0;
		FileType type;
		if (ParseFileName(entry.path().filename().string(), &number, &type) && type == FileType::kTableFile)
		{
			++table_files;
		}
	}
	EXPECT_EQ(table_files, 0);
}

TEST_F(FlushCompactionTest, BackgroundErrorPreventsCompactionScheduling)
{
	ControlledEnv env(Env::Default());

	Options options;
	options.env = &env;
	options.create_if_missing = true;
	options.write_buffer_size = 128;

	auto open = DBImpl::OpenInternal(options, "test_bg_error_stall");
	ASSERT_TRUE(open.has_value()) << open.error().ToString();
	auto db = std::move(open.value());
	auto* impl = db.get();

	// Inject background error before any writes.
	// MaybeScheduleCompaction checks bg_error_ before scheduling.
	impl->TEST_SetBackgroundError(Status::IOError("injected compaction stall"));

	for (int i = 0; i < 32; ++i)
	{
		Status s = db->Put("k" + std::to_string(i), std::string(64, 'v'));
		// Writes will fail once the memtable fills and bg_error_ blocks rotation.
		if (!s.ok())
		{
			EXPECT_TRUE(s.IsIOError()) << s.ToString();
			break;
		}
	}

	// bg_error_ gates MaybeScheduleCompaction — no background lane should have started.
	EXPECT_EQ(impl->TEST_BackgroundCompactionStartCount(), 0);
}

TEST_F(FlushCompactionTest, CompactionSingleFlightPreservedWithStructController)
{
	ControlledEnv env(Env::Default());

	Options options;
	options.env = &env;
	options.create_if_missing = true;
	options.write_buffer_size = 128;

	auto open = DBImpl::OpenInternal(options, "test_single_flight");
	ASSERT_TRUE(open.has_value()) << open.error().ToString();
	auto db = std::move(open.value());
	auto* impl = db.get();
	impl->TEST_HoldBackgroundCompaction(true);

	// Write until the memtable fills and an imm_ is created.
	// The controller should launch exactly one background flush lane.
	for (int i = 0; i < 32; ++i)
	{
		ASSERT_TRUE(db->Put("k" + std::to_string(i), std::string(64, 'v')).ok());
		if (impl->TEST_HasImmutableMemTable())
		{
			break;
		}
	}
	ASSERT_TRUE(impl->TEST_HasImmutableMemTable());
	ASSERT_TRUE(WaitUntil([impl] { return impl->TEST_HasInFlightCompaction(); }, std::chrono::milliseconds(2000)));
	ASSERT_TRUE(WaitUntil([impl] { return impl->TEST_BackgroundCompactionStartCount() >= 1; }, std::chrono::milliseconds(2000)));
	const int scheduled_first = impl->TEST_BackgroundCompactionStartCount();
	EXPECT_TRUE(impl->TEST_HasInFlightCompaction());

	impl->TEST_ScheduleCompaction();
	impl->TEST_ScheduleCompaction();
	impl->TEST_ScheduleCompaction();
	std::this_thread::sleep_for(std::chrono::milliseconds(50));
	EXPECT_EQ(impl->TEST_BackgroundCompactionStartCount(), scheduled_first);
	EXPECT_TRUE(impl->TEST_HasInFlightCompaction());

	// The new mutable already exceeds 128 bytes, so rotation must wait.
	// The controller lane is still active, so MaybeScheduleCompaction should
	// bail without a second background flush attempt.
	std::atomic<bool> writer_done{ false };
	Status writer_status;
	std::thread writer([&] {
		writer_status = db->Put("blocked", std::string(64, 'v'));
		writer_done.store(true, std::memory_order_release);
	});

	EXPECT_TRUE(WaitUntil([impl] { return impl->TEST_WriterParked(); }, std::chrono::seconds(2)));
	EXPECT_FALSE(writer_done.load(std::memory_order_acquire));

	// Single-flight invariant: no additional background flush attempt.
	EXPECT_EQ(impl->TEST_BackgroundCompactionStartCount(), scheduled_first);

	impl->TEST_HoldBackgroundCompaction(false);
	EXPECT_TRUE(WaitUntil([impl] { return !impl->TEST_HasInFlightCompaction(); }, std::chrono::milliseconds(2000)));
	EXPECT_FALSE(impl->TEST_HasImmutableMemTable());
	writer.join();
	EXPECT_TRUE(writer_status.ok()) << writer_status.ToString();
}

TEST_F(FlushCompactionTest, ObsoleteFileLifecycleGuard)
{
	ControlledEnv env(Env::Default());

	Options options;
	options.env = &env;
	options.create_if_missing = true;
	options.write_buffer_size = 128;

	auto open = DBImpl::OpenInternal(options, "test_obsolete_files");
	ASSERT_TRUE(open.has_value()) << open.error().ToString();
	auto db = std::move(open.value());
	auto* impl = db.get();

	// Write enough entries to fill the memtable, trigger a WAL rotation,
	// and flush the immutable table to an SST file.  Small write_buffer_size ensures
	// the rotation happens within a few writes.  Wait for the background
	// flush to drain before proceeding.
	for (int i = 0; i < 32; ++i)
	{
		ASSERT_TRUE(db->Put("k" + std::to_string(i), std::string(64, 'v')).ok());
	}
	ASSERT_TRUE(WaitUntil([impl] { return !impl->TEST_HasImmutableMemTable(); }, std::chrono::milliseconds(5000)));

	// Distinct single-key ranges can be placed directly in L2.
	EXPECT_GT(impl->TEST_NumLevelFiles(config::kMaxMemCompactLevel), 0);
	EXPECT_EQ(impl->TEST_NumLevelFiles(0), 0);

	// Reopen the DB to verify the flushed data survives and the
	// version-set metadata is consistent with on-disk state.
	db.reset();
	auto reopen = DBImpl::OpenInternal(options, "test_obsolete_files");
	ASSERT_TRUE(reopen.has_value()) << reopen.error().ToString();
	db = std::move(reopen.value());
	const auto get = db->Get("k0");
	ASSERT_TRUE(get.has_value()) << get.error().ToString();
	EXPECT_EQ(get.value(), std::string(64, 'v'));
}

TEST_F(FlushCompactionTest, ReopenAfterPublishedStateRemainsClean)
{
	Options options;
	options.create_if_missing = true;
	options.write_buffer_size = 128;

	auto open = DBImpl::OpenInternal(options, "test_flush_compaction");
	ASSERT_TRUE(open.has_value()) << open.error().ToString();
	auto db = std::move(open.value());
	auto* impl = db.get();

	ASSERT_TRUE(db->Put("reopen_hot", "persisted").ok());
	for (int i = 0; i < 32; ++i)
	{
		ASSERT_TRUE(db->Put("reopen_fill_" + std::to_string(i), std::string(64, 'v')).ok());
	}
	ASSERT_TRUE(WaitUntil([impl] { return !impl->TEST_HasImmutableMemTable(); }, std::chrono::milliseconds(5000)));
	ASSERT_NE(impl->TEST_CurrentSuperVersion(), nullptr);
	EXPECT_TRUE(impl->TEST_PendingOutputsEmpty());

	db.reset();

	auto reopen = DBImpl::OpenInternal(options, "test_flush_compaction");
	ASSERT_TRUE(reopen.has_value()) << reopen.error().ToString();
	auto reopened = std::move(reopen.value());
	auto* reopened_impl = reopened.get();
	ASSERT_NE(reopened_impl->TEST_CurrentSuperVersion(), nullptr);
	EXPECT_TRUE(reopened_impl->TEST_PendingOutputsEmpty());

	auto hot = reopened->Get("reopen_hot");
	ASSERT_TRUE(hot.has_value()) << hot.error().ToString();
	EXPECT_EQ("persisted", hot.value());

	for (int i = 0; i < 32; ++i)
	{
		auto result = reopened->Get("reopen_fill_" + std::to_string(i));
		ASSERT_TRUE(result.has_value()) << result.error().ToString();
		EXPECT_EQ(std::string(64, 'v'), result.value());
	}
}

TEST_F(FlushCompactionTest, WalRecoverySchedulesCompactionBeforeFirstWrite)
{
	Options options;
	options.create_if_missing = true;
	options.write_buffer_size = 4 * 1024 * 1024;
	const std::string value(8192, 'r');
	constexpr int kRecords = config::kL0_StopWritesTrigger;
	{
		auto open = DBImpl::OpenInternal(options, "test_flush_compaction");
		ASSERT_TRUE(open.has_value()) << open.error().ToString();
		auto db = std::move(open.value());
		for (int i = 0; i < kRecords; ++i)
			ASSERT_TRUE(db->Put("recovered_" + std::to_string(i), value).ok());
		// Leave all records in the WAL. Reopening with a smaller buffer will
		// create one L0 table per record before accepting any new writes.
		ASSERT_EQ(db->TEST_NumLevelFiles(0), 0);
	}

	options.write_buffer_size = 4 * 1024;
	auto reopen = DBImpl::OpenInternal(options, "test_flush_compaction");
	ASSERT_TRUE(reopen.has_value()) << reopen.error().ToString();
	auto db = std::move(reopen.value());
	// Assert progress before issuing Put: on regression the test fails in two
	// seconds instead of leaving a writer blocked indefinitely at the L0 limit.
	ASSERT_TRUE(WaitUntil(
	    [&] { return db->TEST_BackgroundCompactionStartCount() > 0 && db->TEST_NumLevelFiles(0) < config::kL0_StopWritesTrigger; },
	    std::chrono::milliseconds(2000)))
	    << "Recovered L0 backlog has no running compaction";
	ASSERT_TRUE(db->Put("after_recovery", "written").ok());
	for (int i = 0; i < kRecords; ++i)
	{
		auto result = db->Get("recovered_" + std::to_string(i));
		ASSERT_TRUE(result.has_value()) << result.error().ToString();
		EXPECT_EQ(*result, value);
	}
}

TEST_F(FlushCompactionTest, ManifestRecoverySchedulesCompactionWithoutWrites)
{
	Options options;
	options.create_if_missing = true;
	{
		auto open = DBImpl::OpenInternal(options, "test_flush_compaction");
		ASSERT_TRUE(open.has_value()) << open.error().ToString();
		auto db = std::move(open.value());
		InstallL0FilesWithoutScheduling(*db, config::kL0_CompactionTrigger);
		ASSERT_EQ(db->TEST_NumLevelFiles(0), config::kL0_CompactionTrigger);
	}

	auto reopen = DBImpl::OpenInternal(options, "test_flush_compaction");
	ASSERT_TRUE(reopen.has_value()) << reopen.error().ToString();
	auto db = std::move(reopen.value());
	// Existing MANIFEST pressure must make progress even for a read-only caller,
	// below the write-stop threshold and without another memtable rotation.
	EXPECT_TRUE(WaitUntil(
	    [&] { return db->TEST_BackgroundCompactionStartCount() > 0 && db->TEST_NumLevelFiles(0) < config::kL0_CompactionTrigger; },
	    std::chrono::milliseconds(2000)));
}
