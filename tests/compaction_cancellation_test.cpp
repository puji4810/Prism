#include "async_runtime.h"
#include "comparator.h"
#include "db_impl.h"
#include "env.h"
#include "filename.h"
#include "table/table_builder.h"
#include "runtime_metrics.h"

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
#include <utility>
#include <vector>

using namespace prism;
using namespace std::chrono_literals;

namespace
{
	struct TableEntry
	{
		std::string user_key;
		SequenceNumber sequence;
		ValueType type;
		std::string value;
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

	void FillUntilImmutable(DBImpl* db, const std::string& prefix, std::vector<std::pair<std::string, std::string>>* kvs = nullptr)
	{
		for (int i = 0; i < 64; ++i)
		{
			const std::string key = prefix + std::to_string(i);
			const std::string value(64, static_cast<char>('a' + (i % 26)));
			ASSERT_TRUE(db->Put(key, value).ok());
			if (kvs != nullptr)
			{
				kvs->push_back({ key, value });
			}
			if (db->TEST_HasImmutableMemTable())
			{
				return;
			}
		}
		FAIL() << "immutable memtable was not created";
	}

	class BlockingTableFileEnv final: public EnvWrapper
	{
	public:
		explicit BlockingTableFileEnv(Env* target)
		    : EnvWrapper(target)
		{
		}

		void EnableAppendBlock(int skip_files = 0) noexcept
		{
			skip_files_ = skip_files;
			block_table_appends_.store(true, std::memory_order_release);
			append_block_consumed_.store(false, std::memory_order_release);
		}

		void DisableAppendBlock() noexcept { block_table_appends_.store(false, std::memory_order_release); }

		bool WaitForBlockedAppend(std::chrono::milliseconds timeout) { return append_started_.try_acquire_for(timeout); }

		void ReleaseBlockedAppend() { release_append_.release(); }

		void BlockNextTableSync() { block_table_sync_ = true; }
		bool WaitForTableSync() { return table_sync_started_.try_acquire_for(5s); }
		void ReleaseTableSync() { release_table_sync_.release(); }

		void BlockNextManifestSync() { block_sync_ = true; }
		void FailAfterNextManifestSync() { fail_sync_ = true; }
		bool WaitForManifestSync() { return sync_started_.try_acquire_for(5s); }
		void ReleaseManifestSync() { release_sync_.release(); }
		int ManifestSyncs() const { return syncs_.load(); }

		Result<std::unique_ptr<WritableFile>> NewWritableFile(const std::string& fname) override
		{
			auto file = target()->NewWritableFile(fname);
			if (!file.has_value())
			{
				return file;
			}

			uint64_t number = 0;
			FileType type;
			const std::filesystem::path path(fname);
			if (!ParseFileName(path.filename().string(), &number, &type))
				return file;
			if (type == FileType::kTableFile && skip_files_.load() > 0)
			{
				--skip_files_;
				return file;
			}
			if (type != FileType::kTableFile && type != FileType::kDescriptorFile)
				return file;
			return std::make_unique<BlockingWritableFile>(this, std::move(*file), type);
		}

	private:
		class BlockingWritableFile final: public WritableFile
		{
		public:
			BlockingWritableFile(BlockingTableFileEnv* env, std::unique_ptr<WritableFile> target, FileType type)
			    : env_(env)
			    , target_(std::move(target))
			    , type_(type)
			{
			}

			Status Append(const Slice& data) override
			{
				if (type_ == FileType::kTableFile && env_->block_table_appends_.load(std::memory_order_acquire))
				{
					bool expected = false;
					if (env_->append_block_consumed_.compare_exchange_strong(expected, true, std::memory_order_acq_rel))
					{
						env_->append_started_.release();
						env_->release_append_.acquire();
					}
				}
				return target_->Append(data);
			}

			Status Close() override { return target_->Close(); }
			Status Flush() override { return target_->Flush(); }
			Status Sync() override
			{
				if (type_ != FileType::kDescriptorFile)
				{
					if (env_->block_table_sync_.exchange(false))
					{
						env_->table_sync_started_.release();
						env_->release_table_sync_.acquire();
					}
					return target_->Sync();
				}
				++env_->syncs_;
				if (env_->block_sync_.exchange(false))
				{
					env_->sync_started_.release();
					env_->release_sync_.acquire();
				}
				auto s = target_->Sync();
				if (s.ok() && env_->fail_sync_.exchange(false))
					return Status::IOError("injected error after durable MANIFEST sync");
				return s;
			}

		private:
			BlockingTableFileEnv* env_;
			std::unique_ptr<WritableFile> target_;
			FileType type_;
		};

		std::atomic<int> skip_files_{ 0 };
		std::atomic<int> syncs_{ 0 };
		std::atomic<bool> block_table_sync_{ false };
		std::binary_semaphore table_sync_started_{ 0 };
		std::binary_semaphore release_table_sync_{ 0 };
		std::atomic<bool> block_sync_{ false };
		std::atomic<bool> fail_sync_{ false };
		std::binary_semaphore sync_started_{ 0 };
		std::binary_semaphore release_sync_{ 0 };
		std::atomic<bool> block_table_appends_{ false };
		std::atomic<bool> append_block_consumed_{ false };
		std::binary_semaphore append_started_{ 0 };
		std::binary_semaphore release_append_{ 0 };
	};

	// A marker on a single-worker FIFO only runs once the builder returned.
	bool WorkerAdvanced(BlockingExecutor& executor)
	{
		auto done = std::make_shared<std::binary_semaphore>(0);
		executor.Submit([done] { done->release(); });
		return done->try_acquire_for(5s);
	}

	int CountFiles(DBImpl* db, FileType wanted)
	{
		int count = 0;
		for (const auto& entry : std::filesystem::directory_iterator(db->TEST_DBName()))
		{
			uint64_t number;
			FileType type;
			if (ParseFileName(entry.path().filename().string(), &number, &type) && type == wanted)
				++count;
		}
		return count;
	}

	void AddTableFile(DBImpl* db, const std::string& dbname, int level, const std::vector<TableEntry>& entries)
	{
		ASSERT_FALSE(entries.empty());
		struct EncodedEntry
		{
			std::string key;
			std::string value;
			InternalKey internal_key;
		};
		std::vector<EncodedEntry> encoded;
		encoded.reserve(entries.size());
		InternalKeyComparator icmp(BytewiseComparator());
		for (const auto& entry : entries)
		{
			InternalKey internal_key(entry.user_key, entry.sequence, entry.type);
			encoded.push_back(EncodedEntry{ internal_key.Encode().ToString(), entry.value, internal_key });
		}
		std::sort(encoded.begin(), encoded.end(),
		    [&icmp](const EncodedEntry& lhs, const EncodedEntry& rhs) { return icmp.Compare(lhs.key, rhs.key) < 0; });

		const uint64_t file_number = db->TEST_NewFileNumber();
		const std::string filename = TableFileName(dbname, file_number);
		auto file_result = db->TEST_Env()->NewWritableFile(filename);
		ASSERT_TRUE(file_result.has_value()) << file_result.error().ToString();

		TableBuilder builder(db->TEST_Options(), file_result.value().get());
		for (const auto& item : encoded)
		{
			builder.Add(item.key, item.value);
		}
		const InternalKey& smallest = encoded.front().internal_key;
		const InternalKey& largest = encoded.back().internal_key;

		ASSERT_TRUE(builder.Finish().ok());
		ASSERT_TRUE(file_result.value()->Sync().ok());
		ASSERT_TRUE(file_result.value()->Close().ok());
		ASSERT_TRUE(db->TEST_AddFileToVersion(level, file_number, builder.FileSize(), smallest, largest).ok());
	}

	void AddCompactionInputs(DBImpl* db)
	{
		AddTableFile(db, db->TEST_DBName(), 0, { TableEntry{ "a", 1, kTypeValue, "va0" }, TableEntry{ "d", 1, kTypeValue, "vd0" } });
		AddTableFile(db, db->TEST_DBName(), 0, { TableEntry{ "b", 1, kTypeValue, "vb1" }, TableEntry{ "e", 1, kTypeValue, "ve1" } });
		AddTableFile(db, db->TEST_DBName(), 0, { TableEntry{ "c", 1, kTypeValue, "vc2" }, TableEntry{ "f", 1, kTypeValue, "vf2" } });
		AddTableFile(db, db->TEST_DBName(), 0, { TableEntry{ "d", 0, kTypeValue, "vd3" }, TableEntry{ "g", 1, kTypeValue, "vg3" } });
	}

	void AddLargeCompactionInputs(DBImpl* db)
	{
		for (int file = 0; file < 4; ++file)
		{
			std::vector<TableEntry> entries;
			entries.reserve(512);
			for (int key = 0; key < 512; ++key)
			{
				entries.push_back(TableEntry{ "compaction_key_" + std::to_string(key), static_cast<SequenceNumber>(4 - file), kTypeValue,
				    std::string(64, static_cast<char>('a' + file)) });
			}
			AddTableFile(db, db->TEST_DBName(), 0, entries);
		}
	}
}

class CompactionCancellationTest: public ::testing::Test
{
protected:
	void TearDown() override
	{
		std::error_code ec;
		std::filesystem::remove_all("test_prestart_compaction_cancel", ec);
		std::filesystem::remove_all("test_running_compaction_cancel", ec);
		std::filesystem::remove_all("test_writer_release_after_cancel", ec);
		std::filesystem::remove_all("test_shutdown_quiescence_running_compaction", ec);
		std::filesystem::remove_all("test_priority_flush_during_level_compaction", ec);
		std::filesystem::remove_all("test_shared_flush_worker", ec);
	}

	void SetUp() override
	{
#ifdef PRISM_RUNTIME_METRICS
		RuntimeMetrics::Instance().Reset();
#endif
	}
};

TEST_F(CompactionCancellationTest, PreStartCompactionCancelledBeforeExecution)
{
	Options options;
	options.create_if_missing = true;
	options.write_buffer_size = 128;

	auto open = DBImpl::OpenInternal(options, "test_prestart_compaction_cancel");
	ASSERT_TRUE(open.has_value()) << open.error().ToString();
	auto db = std::move(open.value());
	auto* impl = db.get();
	impl->TEST_HoldBackgroundCompaction(true);

	std::vector<std::pair<std::string, std::string>> kvs;
	FillUntilImmutable(impl, "seed", &kvs);
	ASSERT_TRUE(WaitUntil([impl] { return impl->TEST_BackgroundCompactionStartCount() >= 1; }, 5s));
#ifdef PRISM_RUNTIME_METRICS
	EXPECT_EQ(RuntimeMetrics::Instance().active_compaction_lane.load(std::memory_order_relaxed), 1);
#endif

	impl->TEST_RequestCompactionStop();
	impl->TEST_HoldBackgroundCompaction(false);
	ASSERT_TRUE(WaitUntil([impl] { return !impl->TEST_HasInFlightCompaction(); }, 5s));
#ifdef PRISM_RUNTIME_METRICS
	EXPECT_EQ(RuntimeMetrics::Instance().active_compaction_lane.load(std::memory_order_relaxed), 0);
#endif
	EXPECT_TRUE(impl->TEST_HasImmutableMemTable());
	EXPECT_EQ(impl->TEST_NumLevelFiles(0), 0);

	db.reset();
	open = DBImpl::OpenInternal(options, "test_prestart_compaction_cancel");
	ASSERT_TRUE(open.has_value()) << open.error().ToString();
	db = std::move(open.value());
	for (const auto& entry : { kvs.front(), kvs.back() })
	{
		auto value = db->Get(entry.first);
		ASSERT_TRUE(value.has_value()) << value.error().ToString();
		EXPECT_EQ(value.value(), entry.second);
	}
}

TEST_F(CompactionCancellationTest, RunningCompactionStopsAtCheckpoint)
{
	BlockingTableFileEnv env(Env::Default());
	Options options;
	options.env = &env;
	options.create_if_missing = true;

	auto open = DBImpl::OpenInternal(options, "test_running_compaction_cancel");
	ASSERT_TRUE(open.has_value()) << open.error().ToString();
	auto db = std::move(open.value());
	auto* impl = db.get();
	ASSERT_TRUE(db->Put("sequence_seed", "seed").ok());

	AddCompactionInputs(impl);
	env.EnableAppendBlock();
	impl->TEST_ScheduleCompaction();
	ASSERT_TRUE(env.WaitForBlockedAppend(5s));
#ifdef PRISM_RUNTIME_METRICS
	EXPECT_EQ(RuntimeMetrics::Instance().active_compaction_lane.load(std::memory_order_relaxed), 1);
#endif

	impl->TEST_RequestCompactionStop();
	env.ReleaseBlockedAppend();
	ASSERT_TRUE(WaitUntil([impl] { return !impl->TEST_HasInFlightCompaction(); }, 5s));
#ifdef PRISM_RUNTIME_METRICS
	EXPECT_EQ(RuntimeMetrics::Instance().active_compaction_lane.load(std::memory_order_relaxed), 0);
#endif

	EXPECT_TRUE(impl->TEST_PendingOutputsEmpty());
	EXPECT_EQ(impl->TEST_NumLevelFiles(0), 4);
	EXPECT_EQ(impl->TEST_NumLevelFiles(1), 0);

	env.DisableAppendBlock();
	db.reset();
	open = DBImpl::OpenInternal(options, "test_running_compaction_cancel");
	ASSERT_TRUE(open.has_value()) << open.error().ToString();
	db = std::move(open.value());
	for (const auto& key : { std::string("a"), std::string("d") })
	{
		auto value = db->Get(key);
		ASSERT_TRUE(value.has_value()) << value.error().ToString();
		EXPECT_FALSE(value.value().empty());
	}
}

TEST_F(CompactionCancellationTest, CleanupProtectsFinishedAndOpenShardsUntilCancellation)
{
	BlockingTableFileEnv env(Env::Default());
	Options options;
	options.env = &env;
	options.create_if_missing = true;
	options.block_size = 128;
	options.max_file_size = 4096;
	auto open = DBImpl::OpenInternal(options, "test_running_compaction_cancel");
	ASSERT_TRUE(open.has_value());
	auto db = std::move(*open);
	AddLargeCompactionInputs(db.get());

	env.EnableAppendBlock(1);
	db->TEST_ScheduleCompaction();
	ASSERT_TRUE(env.WaitForBlockedAppend(5s));
	db->TEST_RemoveObsoleteFiles();
	EXPECT_EQ(CountFiles(db.get(), FileType::kTableFile), 6);
	EXPECT_FALSE(db->TEST_PendingOutputsEmpty());
	db->TEST_RequestCompactionStop();
	env.ReleaseBlockedAppend();
	ASSERT_TRUE(WaitUntil([&] { return !db->TEST_HasInFlightCompaction(); }, 5s));
	EXPECT_TRUE(db->TEST_PendingOutputsEmpty());
	EXPECT_EQ(CountFiles(db.get(), FileType::kTableFile), 4);
	EXPECT_EQ(db->TEST_NumLevelFiles(0), 4);
}

TEST_F(CompactionCancellationTest, ChangedDestinationDiscardsUnpublishedMerge)
{
	BlockingTableFileEnv env(Env::Default());
	Options options;
	options.env = &env;
	options.create_if_missing = true;
	auto open = DBImpl::OpenInternal(options, "test_running_compaction_cancel");
	ASSERT_TRUE(open.has_value());
	auto db = std::move(*open);
	ASSERT_TRUE(db->Put("seed", "value").ok());
	AddCompactionInputs(db.get());
	env.EnableAppendBlock();
	std::thread merge([&] { EXPECT_TRUE(db->TEST_RunPickedCompaction().ok()); });
	const bool blocked = env.WaitForBlockedAppend(5s);
	EXPECT_TRUE(blocked);
	if (blocked)
		AddTableFile(db.get(), db->TEST_DBName(), 1, { TableEntry{ "bb", 1, kTypeValue, "new" } });
	env.ReleaseBlockedAppend();
	merge.join();
	EXPECT_TRUE(db->TEST_PendingOutputsEmpty());
	EXPECT_EQ(db->TEST_NumLevelFiles(0), 4);
	EXPECT_EQ(db->TEST_NumLevelFiles(1), 1);
	EXPECT_EQ(CountFiles(db.get(), FileType::kTableFile), 5);
	EXPECT_EQ(db->Get("bb").value_or(""), "new");
}

TEST_F(CompactionCancellationTest, FlushAndWALAdvanceWhileMergeTableSyncIsBlocked)
{
	BlockingTableFileEnv env(Env::Default());
	CpuThreadPool pool(2);
	AsyncRuntime runtime(pool, { .max_lane_threads = 5, .enable_parallel_flush = true });
	ASSERT_NE(runtime.FlushExecutor(), nullptr);
	Options options;
	options.env = &env;
	options.create_if_missing = true;
	options.write_buffer_size = 8192;
	const std::string dir = "test_priority_flush_during_level_compaction";
	auto open = DBImpl::OpenInternal(options, dir, &runtime);
	ASSERT_TRUE(open.has_value());
	auto db = std::move(*open);
	ASSERT_TRUE(db->Put("seed", "v").ok());
	AddCompactionInputs(db.get());
	ReadOptions snapshot;
	snapshot.snapshot_handle = db->CaptureSnapshot();
	const std::string value(16384, 'z');
	ASSERT_TRUE(db->Put("d", value).ok());
	env.BlockNextTableSync();
	db->TEST_ScheduleCompaction();
	const bool blocked = env.WaitForTableSync();
	if (!blocked)
		env.ReleaseTableSync();
	ASSERT_TRUE(blocked);

	EXPECT_TRUE(db->Put("second", value).ok());
	EXPECT_TRUE(WorkerAdvanced(*runtime.FlushExecutor()));
	EXPECT_FALSE(db->TEST_HasImmutableMemTable());
	EXPECT_EQ(db->TEST_NumLevelFiles(0), 5);
	EXPECT_TRUE(db->TEST_HasInFlightCompaction());
	EXPECT_FALSE(db->TEST_PendingOutputsEmpty());
	if (!db->TEST_HasImmutableMemTable())
	{
		// Rotate a second time without giving the merge a single checkpoint.
		EXPECT_TRUE(db->Delete("d").ok());
		EXPECT_TRUE(WorkerAdvanced(*runtime.FlushExecutor()));
		EXPECT_EQ(db->TEST_NumLevelFiles(0), 6);
		EXPECT_LE(CountFiles(db.get(), FileType::kLogFile), 2);
	}
	env.ReleaseTableSync();
	ASSERT_TRUE(WaitUntil([&] { return !db->TEST_HasInFlightCompaction(); }, 5s));
	EXPECT_EQ(db->TEST_NumLevelFiles(0), 2);
	EXPECT_EQ(db->TEST_NumLevelFiles(1), 1);
	EXPECT_EQ(db->Get(snapshot, "d").value_or(""), "vd0");
	EXPECT_FALSE(db->Get("d"));
	EXPECT_TRUE(db->TEST_PendingOutputsEmpty());
#ifdef PRISM_RUNTIME_METRICS
	EXPECT_EQ(RuntimeMetrics::Instance().compaction_in_job_flush_count.load(), 0u);
#endif
	db.reset();
	open = DBImpl::OpenInternal(options, dir, &runtime);
	ASSERT_TRUE(open.has_value());
	db = std::move(*open);
	EXPECT_EQ(db->Get("second").value_or(""), value);
	auto deleted = db->Get("d");
	ASSERT_FALSE(deleted);
	EXPECT_TRUE(deleted.error().IsNotFound());
}

TEST_F(CompactionCancellationTest, StopDiscardsBothBuildersBeforeManifestIO)
{
	BlockingTableFileEnv env(Env::Default());
	CpuThreadPool pool(2);
	AsyncRuntime runtime(pool, { .max_lane_threads = 5, .enable_parallel_flush = true });
	Options options;
	options.env = &env;
	options.create_if_missing = true;
	options.write_buffer_size = 8192;
	const std::string dir = "test_priority_flush_during_level_compaction";
	auto open = DBImpl::OpenInternal(options, dir, &runtime);
	ASSERT_TRUE(open.has_value());
	auto db = std::move(*open);
	const std::string value(16384, 'v');
	ASSERT_TRUE(db->Put("seed", value).ok());
	AddCompactionInputs(db.get());
	const auto before = env.ManifestSyncs();
	env.BlockNextTableSync();
	db->TEST_ScheduleCompaction();
	const bool blocked = env.WaitForTableSync();
	if (!blocked)
		env.ReleaseTableSync();
	ASSERT_TRUE(blocked);

	env.EnableAppendBlock();
	EXPECT_TRUE(db->Put("trigger", "ok").ok());
	EXPECT_TRUE(env.WaitForBlockedAppend(5s));
#ifdef PRISM_RUNTIME_METRICS
	EXPECT_EQ(RuntimeMetrics::Instance().active_compaction_lane.load(), 2);
#endif
	db->TEST_RequestCompactionStop();
	env.ReleaseBlockedAppend();
	env.ReleaseTableSync();
	ASSERT_TRUE(WaitUntil([&] { return !db->TEST_HasInFlightCompaction(); }, 5s));
	EXPECT_TRUE(db->TEST_HasImmutableMemTable());
	EXPECT_TRUE(db->TEST_PendingOutputsEmpty());
	EXPECT_EQ(env.ManifestSyncs(), before);
	EXPECT_EQ(CountFiles(db.get(), FileType::kTableFile), 4);
	EXPECT_GE(CountFiles(db.get(), FileType::kLogFile), 2);
	db.reset();
	open = DBImpl::OpenInternal(options, dir, &runtime);
	ASSERT_TRUE(open.has_value());
	db = std::move(*open);
	EXPECT_EQ(db->Get("seed").value_or(""), value);
	EXPECT_EQ(db->Get("trigger").value_or(""), "ok");
}

TEST_F(CompactionCancellationTest, ReadyMergeQueuesBehindFlushManifestSync)
{
	BlockingTableFileEnv env(Env::Default());
	CpuThreadPool pool(2);
	AsyncRuntime runtime(pool, { .enable_parallel_flush = true });
	Options options;
	options.env = &env;
	options.create_if_missing = true;
	options.write_buffer_size = 8192;
	const std::string dir = "test_priority_flush_during_level_compaction";
	auto open = DBImpl::OpenInternal(options, dir, &runtime);
	ASSERT_TRUE(open.has_value());
	auto db = std::move(*open);
	const std::string value(16384, 'v');
	ASSERT_TRUE(db->Put("seed", value).ok());
	AddCompactionInputs(db.get());
	const auto before = env.ManifestSyncs();
	env.BlockNextTableSync();
	db->TEST_ScheduleCompaction();
	const bool blocked = env.WaitForTableSync();
	if (!blocked)
		env.ReleaseTableSync();
	ASSERT_TRUE(blocked);
	env.BlockNextManifestSync();
	EXPECT_TRUE(db->Put("trigger", "ok").ok());
	EXPECT_TRUE(env.WaitForManifestSync());
	env.ReleaseTableSync();
	EXPECT_TRUE(WorkerAdvanced(runtime.CompactionExecutor()));
	db->TEST_RemoveObsoleteFiles();
	EXPECT_EQ(env.ManifestSyncs(), before + 1);
	EXPECT_EQ(CountFiles(db.get(), FileType::kTableFile), 6);
	EXPECT_TRUE(db->TEST_HasImmutableMemTable());
	env.ReleaseManifestSync();
	ASSERT_TRUE(WaitUntil([&] { return !db->TEST_HasInFlightCompaction(); }, 5s));
	EXPECT_EQ(env.ManifestSyncs(), before + 2);
	EXPECT_EQ(db->TEST_NumLevelFiles(0), 1);
	EXPECT_EQ(db->TEST_NumLevelFiles(1), 1);
	EXPECT_TRUE(db->TEST_PendingOutputsEmpty());
	db.reset();
	open = DBImpl::OpenInternal(options, dir, &runtime);
	ASSERT_TRUE(open.has_value());
	db = std::move(*open);
	EXPECT_EQ(db->Get("a").value_or(""), "va0");
	EXPECT_EQ(db->Get("seed").value_or(""), value);
	EXPECT_EQ(db->Get("trigger").value_or(""), "ok");
}

enum class MergeOutcome
{
	Success,
	DurableError,
	CloseDuringSync
};

class QueuedFlushTest: public CompactionCancellationTest, public ::testing::WithParamInterface<MergeOutcome>
{
};

TEST_P(QueuedFlushTest, ReadyFlushQueuesBehindMergeManifestSync)
{
	BlockingTableFileEnv env(Env::Default());
	CpuThreadPool pool(2);
	AsyncRuntime runtime(pool, { .max_lane_threads = 5, .enable_parallel_flush = true });
	ASSERT_NE(runtime.FlushExecutor(), nullptr);
	Options options;
	options.env = &env;
	options.create_if_missing = true;
	options.write_buffer_size = 8192;
	const std::string dir = "test_priority_flush_during_level_compaction";
	auto open = DBImpl::OpenInternal(options, dir, &runtime);
	ASSERT_TRUE(open.has_value());
	auto db = std::move(*open);
	const std::string value(16384, 'v');
	ASSERT_TRUE(db->Put("seed", value).ok());
	AddCompactionInputs(db.get());
	const int before = env.ManifestSyncs();
	env.BlockNextManifestSync();
	if (GetParam() == MergeOutcome::DurableError)
		env.FailAfterNextManifestSync();
	db->TEST_ScheduleCompaction();
	const bool blocked = env.WaitForManifestSync();
	if (!blocked)
		env.ReleaseManifestSync();
	ASSERT_TRUE(blocked);

	EXPECT_TRUE(db->Put("trigger", "ok").ok());
	EXPECT_TRUE(WorkerAdvanced(*runtime.FlushExecutor()));
	for (int i = 0; i < 8; ++i)
		db->TEST_ScheduleCompaction();
	EXPECT_TRUE(WorkerAdvanced(*runtime.FlushExecutor()));
	EXPECT_EQ(db->TEST_BackgroundCompactionStartCount(), 2);
	db->TEST_RemoveObsoleteFiles();
	EXPECT_EQ(env.ManifestSyncs(), before + 1);
	EXPECT_TRUE(db->TEST_HasImmutableMemTable());
	EXPECT_FALSE(db->TEST_PendingOutputsEmpty());
	EXPECT_EQ(CountFiles(db.get(), FileType::kTableFile), 6);
	EXPECT_GE(CountFiles(db.get(), FileType::kLogFile), 2);

	if (GetParam() == MergeOutcome::Success)
	{
		// The first DB still owns its pending flush. The same worker and
		// the only WAL worker must remain available to a second DB.
		Options second = options;
		second.env = Env::Default();
		auto other = DBImpl::OpenInternal(second, "test_shared_flush_worker", &runtime);
		EXPECT_TRUE(other.has_value());
		if (other)
		{
			EXPECT_TRUE((*other)->Put("seed", value).ok());
			EXPECT_TRUE((*other)->Put("trigger", "ok").ok());
			EXPECT_TRUE(WorkerAdvanced(*runtime.FlushExecutor()));
			EXPECT_FALSE((*other)->TEST_HasImmutableMemTable());
			EXPECT_EQ((*other)->Get("seed").value_or(""), value);
		}
	}

	if (GetParam() == MergeOutcome::CloseDuringSync)
	{
		std::atomic<bool> closed{ false };
		std::thread closer([&] {
			EXPECT_TRUE(db->Close().ok());
			closed = true;
		});
		EXPECT_TRUE(WaitUntil(
		    [&] {
			    auto read = db->Get("trigger");
			    return !read && read.error().IsShutdown();
		    },
		    5s));
		EXPECT_FALSE(closed.load());
		env.ReleaseManifestSync();
		closer.join();
		EXPECT_EQ(env.ManifestSyncs(), before + 1);
	}
	else
	{
		env.ReleaseManifestSync();
		ASSERT_TRUE(WaitUntil([&] { return !db->TEST_HasInFlightCompaction(); }, 5s));
		if (GetParam() == MergeOutcome::DurableError)
		{
			EXPECT_EQ(env.ManifestSyncs(), before + 1);
			EXPECT_TRUE(db->Put("rejected", "x").IsIOError());
			EXPECT_TRUE(db->TEST_HasImmutableMemTable());
			db->TEST_RemoveObsoleteFiles();
			EXPECT_EQ(CountFiles(db.get(), FileType::kTableFile), 5);
			EXPECT_GE(CountFiles(db.get(), FileType::kLogFile), 2);
		}
		else
		{
			EXPECT_EQ(env.ManifestSyncs(), before + 2);
			EXPECT_FALSE(db->TEST_HasImmutableMemTable());
			EXPECT_EQ(db->TEST_NumLevelFiles(0), 0);
			EXPECT_EQ(db->TEST_NumLevelFiles(1), 1);
			EXPECT_EQ(db->TEST_NumLevelFiles(2), 1);
		}
	}
	EXPECT_TRUE(db->TEST_PendingOutputsEmpty());

	db.reset();
	open = DBImpl::OpenInternal(options, dir, &runtime);
	ASSERT_TRUE(open.has_value());
	db = std::move(*open);
	EXPECT_EQ(db->TEST_NumLevelFiles(1), 1);
	EXPECT_EQ(db->Get("a").value_or(""), "va0");
	EXPECT_EQ(db->Get("seed").value_or(""), value);
	EXPECT_EQ(db->Get("trigger").value_or(""), "ok");
}

INSTANTIATE_TEST_SUITE_P(
    Install, QueuedFlushTest, ::testing::Values(MergeOutcome::Success, MergeOutcome::DurableError, MergeOutcome::CloseDuringSync));

TEST_F(CompactionCancellationTest, DurableFlushErrorKeepsSstAndBothWalsUntilReopen)
{
	BlockingTableFileEnv env(Env::Default());
	Options options;
	options.env = &env;
	options.create_if_missing = true;
	options.write_buffer_size = 8192;
	const std::string dir = "test_running_compaction_cancel";
	auto open = DBImpl::OpenInternal(options, dir);
	ASSERT_TRUE(open.has_value());
	auto db = std::move(*open);
	const std::string value(16384, 'v');
	ASSERT_TRUE(db->Put("seed", value).ok());
	env.FailAfterNextManifestSync();
	ASSERT_TRUE(db->Put("trigger", "ok").ok());
	ASSERT_TRUE(WaitUntil([&] { return !db->TEST_HasInFlightCompaction(); }, 5s));
	EXPECT_TRUE(db->Put("rejected", "x").IsIOError());
	EXPECT_TRUE(db->TEST_HasImmutableMemTable());
	EXPECT_TRUE(db->TEST_PendingOutputsEmpty());
	db->TEST_RemoveObsoleteFiles();
	EXPECT_EQ(CountFiles(db.get(), FileType::kTableFile), 1);
	EXPECT_GE(CountFiles(db.get(), FileType::kLogFile), 2);
	db.reset();
	open = DBImpl::OpenInternal(options, dir);
	ASSERT_TRUE(open.has_value());
	db = std::move(*open);
	EXPECT_EQ(db->TEST_NumLevelFiles(2), 1);
	EXPECT_EQ(db->Get("seed").value_or(""), value);
	EXPECT_EQ(db->Get("trigger").value_or(""), "ok");
}

TEST_F(CompactionCancellationTest, FlushesImmutableInsideRunningLevelCompaction)
{
	BlockingTableFileEnv env(Env::Default());
	CpuThreadPool pool(2);
	AsyncRuntime runtime(pool, { .max_lane_threads = 4, .enable_parallel_flush = true });
	ASSERT_EQ(runtime.FlushExecutor(), nullptr);
	Options options;
	options.env = &env;
	options.create_if_missing = true;
	options.write_buffer_size = 8192;
	options.block_size = 128;
	options.max_file_size = 64 * 1024 * 1024;

	auto open = DBImpl::OpenInternal(options, "test_priority_flush_during_level_compaction", &runtime);
	ASSERT_TRUE(open.has_value()) << open.error().ToString();
	auto db = std::move(open.value());
	auto* impl = db.get();

	const std::string value(16384, 'v');
	ASSERT_TRUE(db->Put("priority_flush_seed", value).ok());
	AddLargeCompactionInputs(impl);
	env.EnableAppendBlock();
	impl->TEST_ScheduleCompaction();
	ASSERT_TRUE(env.WaitForBlockedAppend(5s));

	auto trigger = db->Put("trigger", "ok");
	EXPECT_TRUE(impl->TEST_HasImmutableMemTable());
	env.ReleaseBlockedAppend();
	ASSERT_TRUE(trigger.ok());
	ASSERT_TRUE(WaitUntil([impl] { return !impl->TEST_HasInFlightCompaction(); }, 5s));
	// The new key is disjoint from all compaction inputs. Only the nested
	// flush rule keeps it in L0 while the L1 output is unpublished.
	auto remaining = impl->TEST_LevelFilesCopy(0);
	ASSERT_EQ(remaining.size(), 1u);
	EXPECT_EQ(remaining.front().smallest.user_key().ToString(), "priority_flush_seed");
	EXPECT_EQ(impl->TEST_NumLevelFiles(2), 0);
	EXPECT_EQ(db->Get("priority_flush_seed").value_or(""), value);
#ifdef PRISM_RUNTIME_METRICS
	EXPECT_GE(RuntimeMetrics::Instance().compaction_in_job_flush_count.load(std::memory_order_relaxed), 1u);
#endif
}

TEST_F(CompactionCancellationTest, MakeRoomForWriteStopRequestedReturnsIoError)
{
	Options options;
	options.create_if_missing = true;
	options.write_buffer_size = 128;

	auto open = DBImpl::OpenInternal(options, "test_writer_release_after_cancel");
	ASSERT_TRUE(open.has_value()) << open.error().ToString();
	auto db = std::move(open.value());
	auto* impl = db.get();
	impl->TEST_HoldBackgroundCompaction(true);

	FillUntilImmutable(impl, "writer_seed");
	ASSERT_TRUE(WaitUntil([impl] { return impl->TEST_BackgroundCompactionStartCount() >= 1; }, 5s));

	std::atomic<bool> writer_done{ false };
	Status writer_status;
	std::thread writer([&] {
		writer_status = db->Put("blocked", "value");
		writer_done.store(true, std::memory_order_release);
	});

	EXPECT_TRUE(WaitUntil([impl] { return impl->TEST_WriterParked(); }, 5s));
	EXPECT_FALSE(writer_done.load(std::memory_order_acquire));

	impl->TEST_RequestCompactionStop();
	impl->TEST_HoldBackgroundCompaction(false);
	ASSERT_TRUE(WaitUntil([&writer_done] { return writer_done.load(std::memory_order_acquire); }, 5s));
	writer.join();
	EXPECT_FALSE(writer_status.ok());
	EXPECT_TRUE(writer_status.IsIOError()) << writer_status.ToString();

	db.reset();
	open = DBImpl::OpenInternal(options, "test_writer_release_after_cancel");
	ASSERT_TRUE(open.has_value()) << open.error().ToString();
}

TEST_F(CompactionCancellationTest, ShutdownQuiescenceWhileCompactionRunning)
{
	BlockingTableFileEnv env(Env::Default());
	Options options;
	options.env = &env;
	options.create_if_missing = true;

	auto open = DBImpl::OpenInternal(options, "test_shutdown_quiescence_running_compaction");
	ASSERT_TRUE(open.has_value()) << open.error().ToString();
	auto db = std::move(open.value());
	auto* impl = db.get();

	AddCompactionInputs(impl);
	env.EnableAppendBlock();
	impl->TEST_ScheduleCompaction();
	ASSERT_TRUE(env.WaitForBlockedAppend(5s));
#ifdef PRISM_RUNTIME_METRICS
	EXPECT_EQ(RuntimeMetrics::Instance().active_compaction_lane.load(std::memory_order_relaxed), 1);
#endif

	std::atomic<bool> destroyed{ false };
	std::thread destroy_thread([&] {
		db.reset();
		destroyed.store(true, std::memory_order_release);
	});

	std::this_thread::sleep_for(50ms);
	EXPECT_FALSE(destroyed.load(std::memory_order_acquire));

	env.ReleaseBlockedAppend();
	ASSERT_TRUE(WaitUntil([&destroyed] { return destroyed.load(std::memory_order_acquire); }, 5s));
	destroy_thread.join();
#ifdef PRISM_RUNTIME_METRICS
	EXPECT_EQ(RuntimeMetrics::Instance().active_compaction_lane.load(std::memory_order_relaxed), 0);
	EXPECT_GE(RuntimeMetrics::Instance().shutdown_wait_count.load(std::memory_order_relaxed), 1u);
	EXPECT_GT(RuntimeMetrics::Instance().shutdown_wait_duration_us.load(std::memory_order_relaxed), 0u);
#endif

	env.DisableAppendBlock();
	open = DBImpl::OpenInternal(options, "test_shutdown_quiescence_running_compaction");
	ASSERT_TRUE(open.has_value()) << open.error().ToString();
}
