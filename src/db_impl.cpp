#include "db_impl.h"

#include "comparator.h"
#include "coding.h"
#include "db.h"
#include "dbformat.h"
#include "env.h"
#include "filename.h"
#include "iterator.h"
#include "log_reader.h"
#include "log_writer.h"
#include "options.h"
#include "async_wal_writer.h"
#include "async_runtime.h"
#include "runtime_metrics.h"
#include "slice.h"
#include "status.h"
#include "table_cache.h"
#include "table/merger.h"
#include "table/table_builder.h"
#include "table/two_level_iterator.h"
#include "version_edit.h"
#include "write_coordinator.h"
#include "write_batch.h"
#include "write_batch_internal.h"

#include "compaction_controller.h"

#include <algorithm>
#include <cassert>
#include <chrono>
#include <cstddef>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <semaphore>
#include <utility>

namespace prism
{
	namespace
	{
		constexpr int kNumNonTableCacheFiles = 10;
		constexpr size_t kDefaultBlockCacheCapacity = 8 * 1024 * 1024;

		Status InvalidSnapshotOwnerStatus() { return Status::InvalidArgument("snapshot does not belong to this database"); }

		Status EmptySnapshotHandleStatus() { return Status::InvalidArgument("snapshot handle is empty"); }

		int TableCacheEntries(const Options& options)
		{
			const int entries = options.max_open_files - kNumNonTableCacheFiles;
			return (entries > 0) ? entries : 1;
		}

		Options SanitizeOpenOptions(const Options& options)
		{
			Options opts = options;
			if (opts.env == nullptr)
			{
				opts.env = Env::Default();
			}
			if (opts.comparator == nullptr)
			{
				opts.comparator = BytewiseComparator();
			}
			return opts;
		}

		AsyncRuntime& DefaultAsyncRuntime()
		{
			static CpuThreadPool cpu_pool(1);
			static AsyncRuntime runtime(cpu_pool);
			return runtime;
		}

#ifdef PRISM_RUNTIME_METRICS
		uint64_t ElapsedUs(std::chrono::steady_clock::time_point start)
		{
			return static_cast<uint64_t>(
			    std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::steady_clock::now() - start).count());
		}

		void RecordMax(std::atomic<uint64_t>& target, uint64_t candidate)
		{
			uint64_t observed = target.load(std::memory_order_relaxed);
			while (candidate > observed
			    && !target.compare_exchange_weak(observed, candidate, std::memory_order_relaxed, std::memory_order_relaxed))
			{
			}
		}
#endif

		Status BuildTable(const std::string& dbname, Env* env, const Options& options, TableCache* table_cache, uint64_t file_number,
		    Iterator* iter, uint64_t* file_size, InternalKey* smallest, InternalKey* largest)
		{
			*file_size = 0;
			smallest->Clear();
			largest->Clear();

			iter->SeekToFirst();
			if (!iter->Valid())
			{
				return iter->status();
			}

			const std::string fname = TableFileName(dbname, file_number);
			Status s;
			auto result = env->NewWritableFile(fname);
			if (!result.has_value())
			{
				return result.error();
			}
			auto file = std::move(result.value());

			TableBuilder builder(options, file.get());
			smallest->DecodeFrom(iter->key());

			for (; iter->Valid(); iter->Next())
			{
				largest->DecodeFrom(iter->key());
				builder.Add(iter->key(), iter->value());
			}

			if (iter->status().ok())
			{
				s = builder.Finish();
			}
			else
			{
				builder.Abandon();
				s = iter->status();
			}

			if (s.ok())
			{
				s = builder.status();
			}

			if (s.ok())
			{
				*file_size = builder.FileSize();
#ifdef PRISM_RUNTIME_METRICS
				const auto sync_start = std::chrono::steady_clock::now();
#endif
				s = file->Sync();
#ifdef PRISM_RUNTIME_METRICS
				RuntimeMetrics::Instance().flush_sst_sync_total_us.fetch_add(ElapsedUs(sync_start), std::memory_order_relaxed);
#endif
			}

			auto closed = file->Close();
			if (s.ok())
				s = std::move(closed);

			if (!s.ok())
				return s;

			std::unique_ptr<Iterator> check_iter(table_cache->NewIterator(ReadOptions(), file_number, *file_size));
			check_iter->SeekToFirst();
			return check_iter->status();
		}

		// L0 files may overlap. Each higher level has at most one candidate.
		struct TableCursor
		{
			int level = 0;
			std::size_t file_index = 0;

			const FileMetaData* Next(const Version& version, const InternalKeyComparator& cmp, const Slice& internal_key)
			{
				const Slice user_key = ExtractUserKey(internal_key);
				auto in_range = [&](const FileMetaData* file) {
					const Slice lo = file->smallest.user_key();
					const Slice hi = file->largest.user_key();
					if (cmp.IsBytewise())
						return user_key.compare(lo) >= 0 && user_key.compare(hi) <= 0;
					const auto* user_cmp = cmp.user_comparator();
					return user_cmp->Compare(user_key, lo) >= 0 && user_cmp->Compare(user_key, hi) <= 0;
				};

				if (level == 0)
				{
					const auto& files = version.files(0);
					while (file_index < files.size())
					{
						const auto* file = files[file_index++];
						if (in_range(file))
							return file;
					}
					++level;
				}
				while (level < kNumLevels)
				{
					const auto& files = version.files(level++);
					if (files.empty())
						continue;
					const auto index = static_cast<std::size_t>(FindFile(cmp, files, internal_key));
					if (index < files.size() && in_range(files[index]))
						return files[index];
				}
				return nullptr;
			}
		};

		struct TableGetState
		{
			const Comparator* user_comparator;
			Slice user_key;
			std::string* value;
			bool value_found = false;
		};

		Status SaveValue(void* arg, const Slice& found_key, const Slice& found_value)
		{
			auto* state = reinterpret_cast<TableGetState*>(arg);
			ParsedInternalKey parsed;
			if (!ParseInternalKey(found_key, &parsed))
			{
				return Status::Corruption("bad internal key");
			}
			if (state->user_comparator->Compare(parsed.user_key, state->user_key) != 0)
			{
				return Status::OK();
			}

			switch (parsed.type)
			{
			case kTypeValue:
				state->value->assign(found_value.data(), found_value.size());
				state->value_found = true;
				return Status::OK();
			case kTypeDeletion:
				return Status::NotFound(Slice());
			default:
				return Status::Corruption("unknown value type");
			}
		}

		struct CompactionOutput
		{
			std::unique_ptr<WritableFile> file;
			std::unique_ptr<TableBuilder> builder;

			bool IsOpen() const { return builder != nullptr; }
		};

		struct FileIteratorState
		{
			TableCache* table_cache;
		};

		class LevelFileNumIterator final: public Iterator
		{
		public:
			LevelFileNumIterator(const InternalKeyComparator* icmp, const std::vector<FileMetaData*>& files)
			    : icmp_(icmp)
			    , files_(files)
			{
			}

			bool Valid() const override { return index_ < files_.size(); }

			void SeekToFirst() override { index_ = 0; }

			void SeekToLast() override
			{
				if (files_.empty())
				{
					index_ = 0;
					return;
				}
				index_ = files_.size() - 1;
			}

			void Seek(const Slice& target) override
			{
				size_t left = 0;
				size_t right = files_.size();
				while (left < right)
				{
					const size_t mid = left + ((right - left) / 2);
					FileMetaData* file = files_[mid];
					if (icmp_->Compare(file->largest.Encode(), target) < 0)
					{
						left = mid + 1;
					}
					else
					{
						right = mid;
					}
				}
				index_ = right;
			}

			void Next() override
			{
				assert(Valid());
				++index_;
			}

			void Prev() override
			{
				assert(Valid());
				if (index_ == 0)
				{
					index_ = files_.size();
					return;
				}
				--index_;
			}

			Slice key() const override
			{
				assert(Valid());
				return files_[index_]->largest.Encode();
			}

			Slice value() const override
			{
				assert(Valid());
				EncodeFixed64(value_buf_, files_[index_]->number);
				EncodeFixed64(value_buf_ + 8, files_[index_]->file_size);
				return Slice(value_buf_, sizeof(value_buf_));
			}

			Status status() const override { return Status::OK(); }

		private:
			const InternalKeyComparator* icmp_;
			std::vector<FileMetaData*> files_;
			size_t index_ = 0;
			mutable char value_buf_[16]{ };
		};

		Iterator* OpenCompactionFileIterator(void* arg, const ReadOptions& options, const Slice& value)
		{
			auto* state = reinterpret_cast<FileIteratorState*>(arg);
			if (value.size() != 16)
			{
				return NewErrorIterator(Status::Corruption("bad file number in compaction iterator"));
			}
			const uint64_t file_number = DecodeFixed64(value.data());
			const uint64_t file_size = DecodeFixed64(value.data() + 8);
			return state->table_cache->NewIterator(options, file_number, file_size);
		}

		class DBIter: public Iterator
		{
		public:
			enum class Direction
			{
				kForward,
				kReverse
			};

			DBIter(const Comparator* user_comparator, Iterator* internal_iter, SequenceNumber sequence)
			    : user_comparator_(user_comparator)
			    , iter_(internal_iter)
			    , sequence_(sequence)
			    , direction_(Direction::kForward)
			    , valid_(false)
			{
			}

			~DBIter() override { delete iter_; }

			bool Valid() const override { return valid_; }

			Slice key() const override
			{
				assert(valid_);
				if (direction_ == Direction::kForward)
				{
					return ExtractUserKey(iter_->key());
				}
				return Slice(saved_key_);
			}

			Slice value() const override
			{
				assert(valid_);
				if (direction_ == Direction::kForward)
				{
					return iter_->value();
				}
				return Slice(saved_value_);
			}

			Status status() const override
			{
				if (status_.ok())
				{
					return iter_->status();
				}
				return status_;
			}

			void SeekToFirst() override
			{
				direction_ = Direction::kForward;
				ClearSavedValue();
				iter_->SeekToFirst();
				if (iter_->Valid())
				{
					FindNextUserEntry(false, &saved_key_ /*temporary*/);
				}
				else
				{
					valid_ = false;
				}
			}

			void SeekToLast() override
			{
				direction_ = Direction::kReverse;
				ClearSavedValue();
				iter_->SeekToLast();
				FindPrevUserEntry();
			}

			void Seek(const Slice& target) override
			{
				direction_ = Direction::kForward;
				ClearSavedValue();
				saved_key_.clear();
				AppendInternalKey(saved_key_, ParsedInternalKey(target, sequence_, kValueTypeForSeek));
				iter_->Seek(saved_key_);
				if (iter_->Valid())
				{
					FindNextUserEntry(false, &saved_key_ /*temporary*/);
				}
				else
				{
					valid_ = false;
				}
			}

			void Next() override
			{
				assert(valid_);

				if (direction_ == Direction::kReverse)
				{
					direction_ = Direction::kForward;
					if (!iter_->Valid())
					{
						iter_->SeekToFirst();
					}
					else
					{
						iter_->Next();
					}
					if (!iter_->Valid())
					{
						valid_ = false;
						saved_key_.clear();
						return;
					}
					// saved_key_ already contains the key to skip past.
				}
				else
				{
					SaveKey(ExtractUserKey(iter_->key()), &saved_key_);
					iter_->Next();
					if (!iter_->Valid())
					{
						valid_ = false;
						saved_key_.clear();
						return;
					}
				}

				FindNextUserEntry(true, &saved_key_);
			}

			void Prev() override
			{
				assert(valid_);

				if (direction_ == Direction::kForward)
				{
					assert(iter_->Valid());
					SaveKey(ExtractUserKey(iter_->key()), &saved_key_);
					while (true)
					{
						iter_->Prev();
						if (!iter_->Valid())
						{
							valid_ = false;
							saved_key_.clear();
							ClearSavedValue();
							return;
						}
						if (user_comparator_->Compare(ExtractUserKey(iter_->key()), saved_key_) < 0)
						{
							break;
						}
					}
					direction_ = Direction::kReverse;
				}

				FindPrevUserEntry();
			}

		private:
			bool ParseKey(ParsedInternalKey* ikey)
			{
				if (!ParseInternalKey(iter_->key(), ikey))
				{
					status_ = Status::Corruption("corrupted internal key in DBIter");
					return false;
				}
				return true;
			}

			void SaveKey(const Slice& k, std::string* dst) { dst->assign(k.data(), k.size()); }

			void ClearSavedValue()
			{
				if (saved_value_.capacity() > 1048576)
				{
					std::string empty;
					std::swap(empty, saved_value_);
				}
				else
				{
					saved_value_.clear();
				}
			}

			void FindNextUserEntry(bool skipping, std::string* skip)
			{
				assert(iter_->Valid());
				assert(direction_ == Direction::kForward);

				do
				{
					ParsedInternalKey ikey;
					if (ParseKey(&ikey) && ikey.sequence <= sequence_)
					{
						switch (ikey.type)
						{
						case kTypeDeletion:
							SaveKey(ikey.user_key, skip);
							skipping = true;
							break;
						case kTypeValue:
							if (skipping && user_comparator_->Compare(ikey.user_key, *skip) <= 0)
							{
								// Hidden.
							}
							else
							{
								valid_ = true;
								saved_key_.clear();
								return;
							}
							break;
						}
					}
					iter_->Next();
				} while (iter_->Valid());

				saved_key_.clear();
				valid_ = false;
			}

			void FindPrevUserEntry()
			{
				assert(direction_ == Direction::kReverse);

				ValueType value_type = kTypeDeletion;
				if (iter_->Valid())
				{
					do
					{
						ParsedInternalKey ikey;
						if (ParseKey(&ikey) && ikey.sequence <= sequence_)
						{
							if ((value_type != kTypeDeletion) && user_comparator_->Compare(ikey.user_key, saved_key_) < 0)
							{
								break;
							}

							value_type = ikey.type;
							if (value_type == kTypeDeletion)
							{
								saved_key_.clear();
								ClearSavedValue();
							}
							else
							{
								const Slice raw_value = iter_->value();
								if (saved_value_.capacity() > raw_value.size() + 1048576)
								{
									std::string empty;
									std::swap(empty, saved_value_);
								}
								SaveKey(ExtractUserKey(iter_->key()), &saved_key_);
								saved_value_.assign(raw_value.data(), raw_value.size());
							}
						}
						iter_->Prev();
					} while (iter_->Valid());
				}

				if (value_type == kTypeDeletion)
				{
					valid_ = false;
					saved_key_.clear();
					ClearSavedValue();
					direction_ = Direction::kForward;
				}
				else
				{
					valid_ = true;
				}
			}

			const Comparator* user_comparator_;
			Iterator* iter_;
			SequenceNumber sequence_;
			Status status_;
			std::string saved_key_;
			std::string saved_value_;
			Direction direction_;
			bool valid_;
		};

		Iterator* NewDBIterator(const Comparator* user_comparator, Iterator* internal_iter, SequenceNumber sequence)
		{
			return new DBIter(user_comparator, internal_iter, sequence);
		}
	}

	// https://isocpp.github.io/CppCoreGuidelines/CppCoreGuidelines#c12-dont-make-data-members-const-or-references-in-a-copyable-or-movable-type
	// Data members that are not const or references should not be made copyable or movable.
	class DBImpl::RecoveryHandler: public WriteBatch::Handler
	{
	public:
		RecoveryHandler(MemTable* mem, SequenceNumber start)
		    : mem_(mem)
		    , sequence_(start)
		{
		}
		RecoveryHandler(const RecoveryHandler&) = delete;
		RecoveryHandler& operator=(const RecoveryHandler&) = delete;
		RecoveryHandler(RecoveryHandler&&) = delete;
		RecoveryHandler& operator=(RecoveryHandler&&) = delete;

		void Put(const Slice& key, const Slice& value) override { mem_->Add(sequence_++, kTypeValue, key, value); }

		void Delete(const Slice& key) override { mem_->Add(sequence_++, kTypeDeletion, key, Slice()); }

	private:
		MemTable* mem_;
		SequenceNumber sequence_;
	};

	class DBImpl::LogFileGuard
	{
	public:
		explicit LogFileGuard(std::unique_ptr<WritableFile> file)
		    : file_(std::move(file))
		    , writer_(std::make_unique<log::Writer>(file_.get()))
		{
		}

		LogFileGuard(const LogFileGuard&) = delete;
		LogFileGuard& operator=(const LogFileGuard&) = delete;
		LogFileGuard(LogFileGuard&&) = delete;
		LogFileGuard& operator=(LogFileGuard&&) = delete;

		log::Writer* writer() const { return writer_.get(); }
		WritableFile* file() const { return file_.get(); }

		Status Close()
		{
			writer_.reset();
			if (file_ == nullptr)
			{
				return Status::OK();
			}

			Status s = file_->Close();
			file_.reset();
			return s;
		}

	private:
		std::unique_ptr<WritableFile> file_;
		std::unique_ptr<log::Writer> writer_;
	};

	Database::Database(std::unique_ptr<DBImpl> impl)
	    : impl_(std::move(impl))
	{
	}

	Database::Database(Database&& other) noexcept = default;

	Database& Database::operator=(Database&& other) noexcept = default;

	Database::~Database() = default;

	Status Database::Close() { return impl_->Close(); }

	Result<Database> Database::Open(const Options& options, const std::string& dbname)
	{
		auto result = DBImpl::OpenInternal(options, dbname);
		if (!result.has_value())
		{
			return std::unexpected(result.error());
		}
		return Database(std::move(result.value()));
	}

	Result<Database> Database::Open(const std::string& dbname)
	{
		Options options;
		options.create_if_missing = true;
		return Open(options, dbname);
	}

	Status Database::Put(const WriteOptions& options, const Slice& key, const Slice& value) { return impl_->Put(options, key, value); }

	Result<std::string> Database::Get(const ReadOptions& options, const Slice& key) { return impl_->Get(options, key); }

	Status Database::Delete(const WriteOptions& options, const Slice& key) { return impl_->Delete(options, key); }

	Status Database::Write(const WriteOptions& options, WriteBatch batch) { return impl_->Write(options, std::move(batch)); }

	std::unique_ptr<Iterator> Database::NewIterator(const ReadOptions& options)
	{
		auto iterator = impl_->NewIterator(options);
		// The iterator can outlive the public handle. Release its engine pin
		// after the children and the SuperVersion cleanup have run.
		auto pin = std::make_unique<std::shared_ptr<DBImpl>>(impl_);
		iterator->RegisterCleanup([](void* arg, void*) { delete static_cast<std::shared_ptr<DBImpl>*>(arg); }, pin.get(), nullptr);
		void(pin.release());
		return iterator;
	}

	Snapshot Database::CaptureSnapshot() { return impl_->CaptureSnapshot(); }

	// Owned by one DB slot (or by recovery). Reserve and destroy under mutex_.
	// During construction only the builder touches files, while cleanup reads
	// the DB's pending set. A completed shard stays protected like an open one.
	struct DBImpl::TableJob
	{
		explicit TableJob(DBImpl& owner)
		    : db(owner)
		{
		}
		TableJob(const TableJob&) = delete;
		TableJob& operator=(const TableJob&) = delete;

		FileMetaData& Reserve()
		{
			auto& file = files.emplace_back();
			file.number = db.versions_->NewFileNumber();
			db.pending_outputs_.insert(file.number);
			return file;
		}

		~TableJob() { assert(files.empty()); }

		void DeferLocked(Operations::Guard& guard)
		{
			assert(ready && db.installing_version_ && !deferred_guard);
			deferred_guard = std::move(guard);
#ifdef PRISM_RUNTIME_METRICS
			ready_at = std::chrono::steady_clock::now();
#endif
		}

		void ReleaseLocked()
		{
			for (const auto& file : files)
				db.pending_outputs_.erase(file.number);
			files.clear();
		}

		std::vector<FileMetaData> RetireLocked()
		{
			for (const auto& file : files)
			{
				auto node = db.pending_outputs_.extract(file.number);
				assert(!node.empty());
				db.retained_outputs_.insert(std::move(node));
			}
			return std::exchange(files, { });
		}

		void DiscardLocked()
		{
			if (files.empty())
				return;
			// Retire the entire batch before dropping mutex_. An overlapping
			// directory scan must not race our eviction and unlink.
			auto retired = RetireLocked();
			db.mutex_.unlock();
			for (const auto& file : retired)
			{
				db.table_cache_->Evict(file.number);
				db.env_->RemoveFile(TableFileName(db.dbname_, file.number));
			}
			db.mutex_.lock();
			for (const auto& file : retired)
				db.retained_outputs_.erase(file.number);
		}

		DBImpl& db;
		std::vector<FileMetaData> files;
		std::unique_ptr<Compaction> merge;
		bool trivial = false;
		bool ready = false;
		// Only set when the builder returns before another worker installs this job.
		Operations::Guard deferred_guard;
#ifdef PRISM_RUNTIME_METRICS
		std::chrono::steady_clock::time_point ready_at;
#endif
	};

	Result<std::unique_ptr<DBImpl>> DBImpl::OpenInternal(const Options& options, const std::string& dbname)
	{
		return OpenInternal(options, dbname, nullptr);
	}

	Result<std::unique_ptr<DBImpl>> DBImpl::OpenInternal(const Options& options, const std::string& dbname, AsyncRuntime* runtime)
	{
		Options opts = SanitizeOpenOptions(options);

		auto impl = std::make_unique<DBImpl>(opts, dbname, runtime);
		Status s = impl->Recover();
		if (!s.ok())
		{
			return std::unexpected(s);
		}
		{
			std::unique_lock<std::shared_mutex> lock(impl->mutex_);
			impl->InstallSuperVersion();
			// Recovery may restore a compaction backlog or create L0 tables while
			// replaying WALs. Start that work before a writer can wait at the L0
			// stop threshold without any background job available to wake it.
			impl->MaybeScheduleCompaction();
		}
		return impl;
	}

	Result<std::unique_ptr<DBImpl>> DBImpl::OpenInternal(const std::string& dbname)
	{
		Options options;
		options.create_if_missing = true;
		return OpenInternal(options, dbname);
	}

	DBImpl::DBImpl(const Options& options, const std::string& dbname, AsyncRuntime* runtime)
	    : env_(options.env)
	    , options_(options)
	    , owned_block_cache_(options.block_cache == nullptr ? NewLRUCache(kDefaultBlockCacheCapacity) : nullptr)
	    , dbname_(dbname)
	    , table_cache_(nullptr)
	    , mem_(nullptr)
	    , internal_comparator_(options.comparator)
	    , versions_(nullptr)
	    , runtime_(runtime != nullptr ? runtime : &DefaultAsyncRuntime())
	    , snapshot_registry_(std::make_shared<SnapshotRegistry>())
	{
		if (owned_block_cache_ != nullptr)
		{
			options_.block_cache = owned_block_cache_.get();
		}
		options_.comparator = &internal_comparator_;

		table_cache_ = new TableCache(dbname_, options_, TableCacheEntries(options_));
		versions_ = std::make_unique<VersionSet>(dbname_, &options_, table_cache_, &internal_comparator_);
		async_wal_writer_ = std::make_unique<AsyncWalWriter>(*runtime_);
		compaction_controller_ = std::make_unique<CompactionController>(*this);
		write_coordinator_ = std::make_unique<WriteCoordinator>(*this, runtime_->DbWriteExecutor());

		mem_ = new MemTable(internal_comparator_);
		mem_->Ref();
	}

	DBImpl::~DBImpl()
	{
		// Public iterators pin their Database. Direct DBImpl users must also
		// destroy iterators before destroying the engine.
		assert(active_iterators_ == 0);
		Close();
	}

	Status DBImpl::Close()
	{
		if (auto result = StartClose({ }))
			return std::move(*result);
		std::unique_lock lock(close_mutex_);
		closed_cv_.wait(lock, [this] { return close_result_.has_value(); });
		return *close_result_;
	}

	// Exactly one caller closes admission. Already closed and Busy complete
	// inline. Other callers join the same drain without keeping a worker busy.
	std::optional<Status> DBImpl::StartClose(CloseCallback callback)
	{
		const bool async = static_cast<bool>(callback);
		{
			std::lock_guard lock(close_mutex_);
			if (close_result_)
				return close_result_;
			if (active_iterators_ != 0)
				return Status::Busy("active iterators");
			if (async)
				close_waiters_.push_back(std::move(callback));
			if (shutting_down_.exchange(true, std::memory_order_acq_rel))
				return std::nullopt;
		}

#ifdef PRISM_RUNTIME_METRICS
		if (!operations_.Idle(kBackgroundSlot))
			shutdown_wait_start_ = std::chrono::steady_clock::now();
#endif
		compaction_controller_->RequestStop();
		// A pending WAL may occupy the only blocking I/O worker. Reject
		// queued writes now, leaving their callbacks on the write executor.
		write_coordinator_->StopAdmission();
		if (async)
		{
			// The DB mutex may still be busy during a MANIFEST update.
			runtime_->BlockingIoExecutor().Submit([this] {
				WakeBackgroundWaiters();
				operations_.CloseAdmission([this] { runtime_->BlockingIoExecutor().Submit([this] { FinishClose(); }); });
			});
			return std::nullopt;
		}

		std::binary_semaphore drained(0);
		WakeBackgroundWaiters();
		operations_.CloseAdmission([&drained] { drained.release(); });
		drained.acquire();
		FinishClose();
		return std::nullopt;
	}

	void DBImpl::WakeBackgroundWaiters()
	{
		// Synchronize with the predicate checks in MakeRoomForWrite and
		// the compaction worker so neither can miss the shutdown wakeup.
		std::unique_lock lock(mutex_);
		NotifyBackgroundProgressLocked();
	}

	void DBImpl::NotifyBackgroundProgressLocked()
	{
		background_work_finished_signal_.notify_all();
		// Consume before posting. Multiple notifications cannot resume a group twice.
		if (writer_retry_)
		{
#ifdef PRISM_RUNTIME_METRICS
			// There is only one in-flight write group. It cannot park again
			// until the serial executor consumes this timestamp.
			writer_retry_posted_at_ = std::chrono::steady_clock::now();
#endif
			runtime_->DbWriteExecutor().Submit(std::move(writer_retry_));
		}
	}

	void DBImpl::FinishClose()
	{
#ifdef PRISM_RUNTIME_METRICS
		if (shutdown_wait_start_)
		{
			RuntimeMetrics::Instance().shutdown_wait_count.fetch_add(1, std::memory_order_relaxed);
			RuntimeMetrics::Instance().shutdown_wait_duration_us.fetch_add(ElapsedUs(*shutdown_wait_start_), std::memory_order_relaxed);
		}
#endif
		// No guard can be acquired from this point on. Keep the stopped
		// coordinator alive for lazy WriteOps that have not been awaited yet.
		{
			std::unique_lock lock(mutex_);
			assert(!compaction_controller_->HasInFlightWork());
			assert(!installing_version_ && !flush_job_ && !merge_job_ && !cleanup_running_);
			if (auto* view = super_version_.exchange(nullptr, std::memory_order_acq_rel))
				view->Unref();
			for (auto& retired : retired_super_versions_)
			{
				for (auto* view : retired)
					view->Unref();
				retired.clear();
			}
			if (imm_)
				std::exchange(imm_, nullptr)->Unref();
			if (mem_)
				std::exchange(mem_, nullptr)->Unref();
		}

		async_wal_writer_.reset();
		Status status = CloseLogFile();
		// The background guard covers creation through publication. Only an
		// unused, empty spare can remain here. Never unlink an adopted log.
		if (spare_log_)
		{
			auto closed = spare_log_->Close();
			spare_log_.reset();
			if (status.ok())
				status = std::move(closed);
			env_->RemoveFile(LogFileName(dbname_, spare_log_number_));
		}
		Status manifest = versions_->CloseManifest();
		if (status.ok())
			status = std::move(manifest);
		versions_.reset();
		delete std::exchange(table_cache_, nullptr);
		owned_block_cache_.reset();
		db_lock_.reset();

		std::vector<CloseCallback> waiters;
		{
			std::lock_guard lock(close_mutex_);
			close_result_ = status;
			waiters.swap(close_waiters_);
			closed_cv_.notify_all();
		}
		// Resuming a waiter can destroy the last handle. Only use locals.
		for (auto& waiter : waiters)
			waiter(status);
	}

	DBImpl::WritePlan::~WritePlan() { Reset(); }

	DBImpl::WritePlan::WritePlan(WritePlan&& other) noexcept
	{
		writer = std::exchange(other.writer, nullptr);
		file = std::exchange(other.file, nullptr);
		commit_target = std::exchange(other.commit_target, nullptr);
		commit_batch = std::move(other.commit_batch);
		sync = std::exchange(other.sync, false);
		visible_sequence = std::exchange(other.visible_sequence, 0);
	}

	DBImpl::WritePlan& DBImpl::WritePlan::operator=(WritePlan&& other) noexcept
	{
		if (this != &other)
		{
			Reset();
			writer = std::exchange(other.writer, nullptr);
			file = std::exchange(other.file, nullptr);
			commit_target = std::exchange(other.commit_target, nullptr);
			commit_batch = std::move(other.commit_batch);
			sync = std::exchange(other.sync, false);
			visible_sequence = std::exchange(other.visible_sequence, 0);
		}
		return *this;
	}

	void DBImpl::WritePlan::CaptureCommitTarget(MemTable* target)
	{
		if (commit_target != nullptr)
		{
			commit_target->Unref();
		}
		commit_target = target;
		if (commit_target != nullptr)
		{
			commit_target->Ref();
		}
	}

	void DBImpl::WritePlan::Reset() noexcept
	{
		if (commit_target != nullptr)
		{
			commit_target->Unref();
			commit_target = nullptr;
		}
		writer = nullptr;
		file = nullptr;
		sync = false;
		visible_sequence = 0;
	}

	DBImpl::PointReadGuard DBImpl::AcquirePointRead()
	{
		static std::atomic<std::size_t> next_shard{ 0 };
		static thread_local const std::size_t shard = next_shard.fetch_add(1, std::memory_order_relaxed) % kPointReadShardCount;

		while (true)
		{
			const std::size_t epoch = point_read_epoch_.load(std::memory_order_acquire);
			auto operation = operations_.TryEnter(epoch * kPointReadShardCount + shard);
			if (!operation || shutting_down_.load(std::memory_order_acquire))
				return { };
			SuperVersion* view = super_version_.load(std::memory_order_acquire);
			if (epoch != point_read_epoch_.load(std::memory_order_acquire) || (view != nullptr && view->point_read_epoch != epoch))
			{
				continue;
			}

			return { this, view, std::move(operation) };
		}
	}

	bool DBImpl::PointReadEpochIdle(std::size_t epoch) const noexcept
	{
		for (std::size_t shard = 0; shard < kPointReadShardCount; ++shard)
		{
			if (!operations_.Idle(epoch * kPointReadShardCount + shard))
			{
				return false;
			}
		}
		return true;
	}

	Status DBImpl::ApplyBatch(const WriteBatch& batch, MemTable* target)
	{
		if (target == nullptr)
		{
			return Status::InvalidArgument("write commit target not set");
		}
		RecoveryHandler handler(target, WriteBatchInternal::Sequence(&batch));
		return batch.Iterate(&handler);
	}

	SequenceNumber DBImpl::FreezeCompactionWatermark() const
	{
		// Precondition: caller holds mutex_ (unique_lock or lock_guard).
		// assert(mutex_.try_lock() == false) would be ideal but is unavailable under shared_mutex.
		auto opt_seq = snapshot_registry_->OldestSequence();
		if (opt_seq.has_value())
		{
			return opt_seq.value();
		}
		// No live snapshots: use the last assigned sequence as the watermark so all
		// superseded values and obsolete tombstones become eligible for reclamation.
		return sequence_ > 0 ? sequence_ - 1 : 0;
	}

	void DBImpl::InstallSuperVersion()
	{
		// Precondition: caller holds unique_lock(mutex_). Publication is serialized by
		// the DB mutex so readers never observe partially constructed state.
		//
		// Point readers enter one of two sharded epochs before loading the published
		// view. A publication switches to the idle epoch and can reclaim everything
		// retired in that epoch's previous use. This closes the load/ref acquire gap
		// without a contended per-read SuperVersion refcount, while allowing obsolete
		// Versions and their SSTs to be reclaimed during normal operation.
		const int old_epoch = retired_index_;
		const int next_epoch = 1 - old_epoch;
		const bool rotate_epoch = PointReadEpochIdle(static_cast<std::size_t>(next_epoch));
		if (rotate_epoch)
		{
			for (SuperVersion* retired : retired_super_versions_[next_epoch])
			{
				retired->Unref();
			}
			retired_super_versions_[next_epoch].clear();
		}
		SuperVersion* sv = new SuperVersion;
		sv->mem = mem_;
		if (sv->mem != nullptr)
		{
			sv->mem->Ref();
		}
		sv->imm = imm_;
		if (sv->imm != nullptr)
		{
			sv->imm->Ref();
		}
		sv->current = versions_->current();
		if (sv->current != nullptr)
		{
			sv->current->Ref();
		}
		sv->sequence = visible_sequence_.load(std::memory_order_acquire);
		sv->point_read_epoch = static_cast<std::size_t>(rotate_epoch ? next_epoch : old_epoch);
		sv->Ref(); // publication reference — released in ~DBImpl()

		SuperVersion* old = super_version_.exchange(sv, std::memory_order_acq_rel);
		if (rotate_epoch)
		{
			point_read_epoch_.store(static_cast<std::size_t>(next_epoch), std::memory_order_release);
			retired_index_ = next_epoch;
		}
		if (old != nullptr)
		{
			retired_super_versions_[old_epoch].push_back(old);
		}
	}

	Status DBImpl::CloseLogFile()
	{
		if (log_file_guard_ == nullptr)
		{
			logfile_number_ = 0;
			return Status::OK();
		}
		Status s = log_file_guard_->Close();
		log_file_guard_.reset();
		logfile_number_ = 0;
		return s;
	}

	Status DBImpl::NewLogFile()
	{
		const uint64_t new_log_number = versions_->NewFileNumber();
		auto result = env_->NewWritableFile(LogFileName(dbname_, new_log_number));
		if (!result.has_value())
		{
			return result.error();
		}
		log_file_guard_ = std::make_unique<LogFileGuard>(std::move(result.value()));
		logfile_number_ = new_log_number;
		visible_sequence_.store(sequence_ - 1, std::memory_order_release);
		return Status::OK();
	}

	Status DBImpl::Recover()
	{
		if (env_ == nullptr)
		{
			return Status::InvalidArgument("env is null");
		}

		Status s = env_->CreateDir(dbname_);
		if (!s.ok())
		{
			return s;
		}

		if (db_lock_ != nullptr)
		{
			return Status::InvalidArgument("db lock already held");
		}
		auto lock = env_->LockFile(LockFileName(dbname_));
		if (!lock.has_value())
		{
			return lock.error();
		}
		db_lock_ = std::move(lock.value());

		auto children_res = env_->GetChildren(dbname_);
		if (!children_res.has_value())
		{
			return children_res.error();
		}

		std::vector<uint64_t> log_numbers;
		bool db_exists = false;
		for (const auto& name : children_res.value())
		{
			uint64_t number = 0;
			FileType type;
			if (!ParseFileName(name, &number, &type))
			{
				continue;
			}
			if (type == FileType::kDBLockFile)
			{
				continue;
			}
			db_exists = true;
			if (type == FileType::kLogFile)
			{
				log_numbers.push_back(number);
			}
		}

		if (!db_exists)
		{
			if (!options_.create_if_missing)
			{
				return Status::InvalidArgument(dbname_, "does not exist (create_if_missing is false)");
			}
		}
		else if (options_.error_if_exists)
		{
			return Status::InvalidArgument(dbname_, "exists (error_if_exists is true)");
		}

		bool save_manifest = false;
		s = versions_->Recover(&save_manifest);
		if (s.IsNotFound())
		{
			if (!options_.create_if_missing)
			{
				return s;
			}
			VersionEdit new_db;
			new_db.SetComparatorName(internal_comparator_.user_comparator()->Name());
			new_db.SetLogNumber(0);
			new_db.SetPrevLogNumber(0);
			std::unique_lock<std::shared_mutex> lock(mutex_);
			s = CommitVersionLocked(new_db);
			if (!s.ok())
			{
				return s;
			}
		}
		else if (!s.ok())
		{
			return s;
		}

		sequence_ = versions_->LastSequence() + 1;

		std::sort(log_numbers.begin(), log_numbers.end());
		std::vector<uint64_t> logs_to_recover;
		for (uint64_t number : log_numbers)
		{
			if (number >= versions_->LogNumber() || number == versions_->PrevLogNumber())
			{
				logs_to_recover.push_back(number);
			}
		}

		s = RecoverLogFiles(logs_to_recover);
		if (!s.ok())
		{
			return s;
		}

		versions_->SetLastSequence(sequence_ - 1);

		if (log_file_guard_ == nullptr)
		{
			s = NewLogFile();
			if (s.ok())
			{
				VersionEdit edit;
				edit.SetLogNumber(logfile_number_);
				std::unique_lock<std::shared_mutex> lock(mutex_);
				s = CommitVersionLocked(edit);
			}
		}
		return s;
	}

	void DBImpl::RemoveObsoleteFiles()
	{
		// A second publication during the unlocked scan or unlink requests
		// another pass. Never have two workers deleting the same files.
		if (cleanup_running_)
		{
			cleanup_requested_ = true;
			return;
		}
		cleanup_running_ = true;
		do
		{
			cleanup_requested_ = false;
			CollectObsoleteFilesLocked();
		} while (cleanup_requested_);
		cleanup_running_ = false;
	}

	void DBImpl::CollectObsoleteFilesLocked()
	{
		// Callers hold mutex_ exclusively. Directory enumeration and unlink can be
		// comparatively expensive on large SST sets, but neither needs to serialize
		// the write planner. Revalidate liveness after enumeration, then unlink the
		// exact immutable file numbers outside the DB mutex.
		mutex_.unlock();
		auto children = env_->GetChildren(dbname_);
		mutex_.lock();
		if (!children.has_value())
		{
			return;
		}

		std::set<uint64_t> live;
		versions_->AddLiveFiles(&live);
		live.insert(retained_outputs_.begin(), retained_outputs_.end());
		for (uint64_t number : pending_outputs_)
		{
			live.insert(number);
		}

		std::vector<std::string> obsolete_files;
		for (const auto& filename : children.value())
		{
			uint64_t number = 0;
			FileType type;
			if (!ParseFileName(filename, &number, &type))
			{
				continue;
			}

			bool keep = true;
			switch (type)
			{
			case FileType::kLogFile:
				// Match recovery. Rotation does not advance the manifest log floor.
				// Both generations stay live until the immutable flush is installed.
				keep = number >= versions_->LogNumber() || number == versions_->PrevLogNumber();
				break;
			case FileType::kDescriptorFile:
				keep = (number >= versions_->ManifestFileNumber());
				break;
			case FileType::kTableFile:
				keep = (live.count(number) > 0);
				break;
			case FileType::kTempFile:
				keep = (live.count(number) > 0);
				break;
			case FileType::kCurrentFile:
			case FileType::kDBLockFile:
			case FileType::kInfoLogFile:
				keep = true;
				break;
			}

			if (!keep)
			{
				if (type == FileType::kTableFile)
				{
					table_cache_->Evict(number);
				}
				obsolete_files.push_back(dbname_ + "/" + filename);
			}
		}

		mutex_.unlock();
		for (const auto& filename : obsolete_files)
		{
			env_->RemoveFile(filename);
		}
		mutex_.lock();
	}

	Status DBImpl::BuildMemTableLocked(MemTable* mem, TableJob& job)
	{
		auto& file = job.Reserve();
		std::unique_ptr<Iterator> iter(mem->NewIterator());
		mutex_.unlock();
		Status s
		    = BuildTable(dbname_, env_, options_, table_cache_, file.number, iter.get(), &file.file_size, &file.smallest, &file.largest);
		mutex_.lock();
		if (s.ok() && file.file_size == 0)
			job.ReleaseLocked();
		return s;
	}

	Iterator* DBImpl::MakeInputIterator(Compaction* compaction)
	{
		assert(compaction != nullptr);

		ReadOptions options;
		options.verify_checksums = options_.paranoid_checks;
		options.fill_cache = false;

		std::vector<Iterator*> list;
		list.reserve((compaction->level() == 0 ? compaction->num_input_files(0) + 1 : 2));

		auto* file_iterator_state = new FileIteratorState{ table_cache_ };
		for (int which = 0; which < 2; ++which)
		{
			const int count = compaction->num_input_files(which);
			if (count == 0)
			{
				continue;
			}

			if (compaction->level() + which == 0)
			{
				for (int index = 0; index < count; ++index)
				{
					FileMetaData* file = compaction->input(which, index);
					list.push_back(table_cache_->NewIterator(options, file->number, file->file_size));
				}
				continue;
			}

			std::vector<FileMetaData*> files;
			files.reserve(static_cast<size_t>(count));
			for (int index = 0; index < count; ++index)
			{
				files.push_back(compaction->input(which, index));
			}

			Iterator* level_file_iter = new LevelFileNumIterator(&internal_comparator_, files);
			list.push_back(NewTwoLevelIterator(level_file_iter, &OpenCompactionFileIterator, file_iterator_state, options));
		}

		if (list.empty())
		{
			delete file_iterator_state;
			return NewEmptyIterator();
		}

		Iterator* merged = NewMergingIterator(&internal_comparator_, list.data(), static_cast<int>(list.size()));
		merged->RegisterCleanup([](void*, void* arg) { delete reinterpret_cast<FileIteratorState*>(arg); }, nullptr, file_iterator_state);
		return merged;
	}

	Status DBImpl::DoCompactionWork(TableJob& job, StopToken stop_token)
	{
		Compaction* compaction = job.merge.get();
		std::unique_ptr<Iterator> input(MakeInputIterator(compaction));
		Status status = input->status();
		if (!status.ok())
		{
			return status;
		}

		const SequenceNumber oldest_snapshot = FreezeCompactionWatermark();

		mutex_.unlock();

		CompactionOutput output;
		auto open_output = [&]() -> Status {
			assert(!output.IsOpen());
			mutex_.lock();
			const auto number = job.Reserve().number;
			mutex_.unlock();
			auto file = env_->NewWritableFile(TableFileName(dbname_, number));
			if (!file)
				return file.error();
			output.file = std::move(*file);
			output.builder = std::make_unique<TableBuilder>(options_, output.file.get());
			return Status::OK();
		};

		auto finish_output = [&]() -> Status {
			assert(output.IsOpen());
			auto& meta = job.files.back();
			Status s = input->status();
			if (s.ok())
				s = output.builder->Finish();
			else
				output.builder->Abandon();
			meta.file_size = output.builder->FileSize();
			output.builder.reset();
			if (s.ok())
				s = output.file->Sync();
			auto closed = output.file->Close();
			output.file.reset();
			if (!s.ok())
				return s;
			if (!closed.ok())
				return closed;

			std::unique_ptr<Iterator> check(table_cache_->NewIterator(ReadOptions(), meta.number, meta.file_size));
			check->SeekToFirst();
			return check->status();
		};

		// Only a shared worker services a flush at a key boundary.
		const bool shared_worker = !runtime_->FlushExecutor();
		auto flush_immutable_if_requested = [&]() -> Status {
			if (!immutable_flush_requested_.load(std::memory_order_acquire))
			{
				return Status::OK();
			}

			mutex_.lock();
			Status flush_status = Status::OK();
			if (imm_ == nullptr)
			{
				// The request was satisfied before this checkpoint.
				immutable_flush_requested_.store(false, std::memory_order_release);
			}
			else if (!bg_error_.ok())
			{
				flush_status = bg_error_;
			}
			else if (!flush_job_ && !shutting_down_.load(std::memory_order_acquire) && !stop_token.StopRequested())
			{
#ifdef PRISM_RUNTIME_METRICS
				const auto flush_start = std::chrono::steady_clock::now();
#endif
				CompactMemTable();
				flush_status = bg_error_;
#ifdef PRISM_RUNTIME_METRICS
				const uint64_t flush_us = ElapsedUs(flush_start);
				auto& metrics = RuntimeMetrics::Instance();
				metrics.compaction_memtable_flush_count.fetch_add(1, std::memory_order_relaxed);
				metrics.compaction_memtable_flush_total_us.fetch_add(flush_us, std::memory_order_relaxed);
				RecordMax(metrics.compaction_memtable_flush_max_us, flush_us);
				metrics.compaction_in_job_flush_count.fetch_add(1, std::memory_order_relaxed);
				metrics.compaction_in_job_flush_total_us.fetch_add(flush_us, std::memory_order_relaxed);
#endif
			}
			mutex_.unlock();
			return flush_status;
		};

		// Per-key tracking state for oldest-live-snapshot-aware drop decisions.
		std::string current_user_key;
		bool has_current_user_key = false;
		SequenceNumber last_sequence_for_key = kMaxSequenceNumber;

		input->SeekToFirst();
		while (input->Valid() && !shutting_down_.load(std::memory_order_acquire))
		{
			if (stop_token.CheckStop())
				break;
			if (shared_worker)
			{
				status = flush_immutable_if_requested();
				if (!status.ok())
					break;
			}

			if (compaction->ShouldStopBefore(input->key()) && output.IsOpen())
			{
				if (stop_token.CheckStop())
					break;
				status = finish_output();
				if (!status.ok())
				{
					break;
				}
			}

			// Determine whether this entry can be reclaimed rather than written to the
			// output.  Two rules mirror LevelDB's compaction visibility model:
			bool drop = false;
			ParsedInternalKey ikey;
			if (!ParseInternalKey(input->key(), &ikey))
			{
				// Unparseable key: reset per-key tracking and pass the entry through so
				// the error is visible to higher layers rather than silently dropped.
				current_user_key.clear();
				has_current_user_key = false;
				last_sequence_for_key = kMaxSequenceNumber;
			}
			else
			{
				const Comparator* const ucmp = internal_comparator_.user_comparator();
				if (!has_current_user_key || ucmp->Compare(ikey.user_key, current_user_key) != 0)
				{
					// First occurrence of this user key during this compaction pass.
					current_user_key.assign(ikey.user_key.data(), ikey.user_key.size());
					has_current_user_key = true;
					last_sequence_for_key = kMaxSequenceNumber;
				}

				// Rule A: a newer entry for the same user key was already emitted to the
				// output at or below the oldest live snapshot, so this earlier entry is
				// invisible to all current and future readers and can be dropped.
				if (last_sequence_for_key <= oldest_snapshot)
				{
					drop = true;
				}
				// Rule B: a deletion marker whose sequence is at or below the oldest live
				// snapshot and which has no surviving data in deeper levels is obsolete —
				// no snapshot could ever observe a difference with or without it.
				else if (ikey.type == kTypeDeletion && ikey.sequence <= oldest_snapshot && compaction->IsBaseLevelForKey(ikey.user_key))
				{
					drop = true;
				}

				last_sequence_for_key = ikey.sequence;
			}

			if (!drop)
			{
				if (!output.IsOpen())
				{
					status = open_output();
					if (!status.ok())
					{
						break;
					}
				}

				if (output.builder->NumEntries() == 0)
				{
					job.files.back().smallest.DecodeFrom(input->key());
				}
				job.files.back().largest.DecodeFrom(input->key());
				output.builder->Add(input->key(), input->value());

				if (output.builder->FileSize() >= compaction->max_output_file_size())
				{
					status = finish_output();
					if (!status.ok())
					{
						break;
					}
				}
			}

			input->Next();
		}

		if (status.ok())
			status = input->status();
		if (output.IsOpen())
		{
			if (status.ok() && !stop_token.CheckStop() && !shutting_down_.load(std::memory_order_acquire))
				status = finish_output();
			else
			{
				output.builder->Abandon();
				output.builder.reset();
				output.file->Close();
				output.file.reset();
			}
		}
		mutex_.lock();
		return status;
	}

	void DBImpl::CompactMemTable()
	{
		assert(imm_ && !flush_job_);
		flush_job_ = std::make_unique<TableJob>(*this);
#ifdef PRISM_RUNTIME_METRICS
		auto& metrics = RuntimeMetrics::Instance();
		const auto queue_us = ElapsedUs(flush_requested_at_);
		metrics.flush_queue_total_us.fetch_add(queue_us, std::memory_order_relaxed);
		RecordMax(metrics.flush_queue_max_us, queue_us);
		if (merge_job_)
			metrics.flush_during_merge_count.fetch_add(1, std::memory_order_relaxed);
		const auto build_start = std::chrono::steady_clock::now();
#endif
		Status s = BuildMemTableLocked(imm_, *flush_job_);
#ifdef PRISM_RUNTIME_METRICS
		metrics.flush_build_total_us.fetch_add(ElapsedUs(build_start), std::memory_order_relaxed);
#endif
		if (!s.ok())
		{
			RecordBackgroundError(s);
			flush_job_->DiscardLocked();
			flush_job_.reset();
			return;
		}
		flush_job_->ready = true;
		DrainReadyInstallsLocked();
	}

	void DBImpl::RecordBackgroundError(const Status& status)
	{
		if (bg_error_.ok())
		{
			bg_error_ = status;
			NotifyBackgroundProgressLocked();
		}
	}

	Status DBImpl::CommitVersionLocked(VersionEdit& edit, TableJob* job)
	{
		// LogAndApply drops mutex_ for MANIFEST I/O. Keep the DB's single
		// install slot occupied through publication, including that interval.
		assert(!installing_version_);
		installing_version_ = true;
		Status s = versions_->LogAndApply(&edit, &mutex_);
		const bool flush = job && job == flush_job_.get();
		if (s.ok())
		{
			if (flush)
			{
				if (options_.enable_write_pacing)
					flush_pacer_.Finish(FlushPacer::Clock::now());
				imm_->Unref();
				imm_ = nullptr;
				immutable_flush_requested_.store(false, std::memory_order_release);
			}
#ifdef PRISM_RUNTIME_METRICS
			RecordMax(RuntimeMetrics::Instance().peak_l0_files, versions_->current()->files(0).size());
#endif
			// OpenInternal publishes the initial read view after recovery.
			if (super_version_.load(std::memory_order_relaxed))
				InstallSuperVersion();
			if (job)
				job->ReleaseLocked();
			if (flush)
				NotifyBackgroundProgressLocked();
		}
		else
		{
			// A failed append or sync can still leave a readable edit on disk.
			// Protect these files until recovery decides which version won.
			if (job)
				job->RetireLocked();
			RecordBackgroundError(s);
		}
		installing_version_ = false;
		return s;
	}

	void DBImpl::DrainReadyInstallsLocked()
	{
		// The current installer will drain both slots. A builder never waits
		// for another worker while holding the DB mutex or an executor thread.
		if (installing_version_)
			return;

		// At most one other builder can hand off a ready job. Keep its
		// operation alive through the cleanup shared by both publications.
		Operations::Guard deferred;
		bool cleanup = false;
		bool prefer_merge = false;
		while ((flush_job_ && flush_job_->ready) || (merge_job_ && merge_job_->ready))
		{
			const bool flush = flush_job_ && flush_job_->ready && !(prefer_merge && merge_job_ && merge_job_->ready);
			auto& slot = flush ? flush_job_ : merge_job_;
			auto& job = *slot;
			job.ready = false;
			if (job.deferred_guard)
			{
				deferred = std::move(job.deferred_guard);
#ifdef PRISM_RUNTIME_METRICS
				auto& metrics = RuntimeMetrics::Instance();
				auto& count = flush ? metrics.flush_deferred_count : metrics.merge_deferred_count;
				auto& wait = flush ? metrics.flush_ready_wait_total_us : metrics.merge_ready_wait_total_us;
				count.fetch_add(1, std::memory_order_relaxed);
				wait.fetch_add(ElapsedUs(job.ready_at), std::memory_order_relaxed);
#endif
			}
			if (!bg_error_.ok() || shutting_down_.load(std::memory_order_acquire) || compaction_controller_->StopRequested()
			    || (job.merge && !job.merge->CanInstall(versions_->current())))
			{
				job.DiscardLocked();
				slot.reset();
				continue;
			}

			VersionEdit flush_edit;
			VersionEdit& edit = flush ? flush_edit : *job.merge->edit();
			int level = 0;
			if (flush)
			{
				if (!merge_job_ && !job.files.empty())
				{
					const auto& file = job.files.front();
					level = versions_->current()->PickLevelForMemTableOutput(file.smallest.user_key(), file.largest.user_key());
				}
				edit.SetPrevLogNumber(0);
				edit.SetLogNumber(logfile_number_);
				versions_->SetLastSequence(sequence_ - 1);
			}
			else
			{
				job.merge->AddInputDeletions(&edit);
				level = job.merge->level_out();
				if (job.trivial)
				{
					const auto* file = job.merge->input(0, 0);
					edit.AddFile(level, file->number, file->file_size, file->smallest, file->largest);
				}
			}
			uint64_t bytes = 0;
			for (const auto& file : job.files)
			{
				edit.AddFile(level, file.number, file.file_size, file.smallest, file.largest);
				bytes += file.file_size;
			}
			if (job.merge && !job.trivial)
				Log(options_.info_log, "Compacted %d@%d + %d@%d files => %lld bytes", job.merge->num_input_files(0), job.merge->level(),
				    job.merge->num_input_files(1), level, static_cast<long long>(bytes));

			Status s = CommitVersionLocked(edit, &job);
			// A long-running parallel merge must not pin every retired WAL.
			if (s.ok() && !job.trivial && (!flush || !merge_job_ || runtime_->FlushExecutor()))
				cleanup = true;
			prefer_merge = flush;
			slot.reset(); // Drop the picked Version before collecting obsolete SSTs.
		}
		if (cleanup && bg_error_.ok())
			RemoveObsoleteFiles();
	}

	Status DBImpl::RunMergeLocked(std::unique_ptr<Compaction> merge, StopToken stop_token, bool trivial)
	{
		assert(!merge_job_);
		merge_job_ = std::make_unique<TableJob>(*this);
		merge_job_->merge = std::move(merge);
		merge_job_->trivial = trivial;
		Status s = trivial ? Status::OK() : DoCompactionWork(*merge_job_, stop_token);
		if (!s.ok() || stop_token.StopRequested())
		{
			merge_job_->DiscardLocked();
			merge_job_.reset();
			return s;
		}
		merge_job_->ready = true;
		DrainReadyInstallsLocked();
		return bg_error_;
	}

	void DBImpl::BackgroundCompaction(StopToken stop_token, bool flush, Operations::Guard& guard)
	{
		if (stop_token.StopRequested() || shutting_down_.load(std::memory_order_acquire) || !bg_error_.ok())
			return;
		if (flush)
		{
			if (!imm_ || flush_job_)
				return;
#ifdef PRISM_RUNTIME_METRICS
			const auto flush_start = std::chrono::steady_clock::now();
#endif
			CompactMemTable();
			if (flush_job_ && flush_job_->ready)
				flush_job_->DeferLocked(guard);
#ifdef PRISM_RUNTIME_METRICS
			const uint64_t flush_us = ElapsedUs(flush_start);
			auto& metrics = RuntimeMetrics::Instance();
			metrics.compaction_memtable_flush_count.fetch_add(1, std::memory_order_relaxed);
			metrics.compaction_memtable_flush_total_us.fetch_add(flush_us, std::memory_order_relaxed);
			RecordMax(metrics.compaction_memtable_flush_max_us, flush_us);
#endif
			return;
		}

		if (merge_job_ || installing_version_)
			return;
		std::unique_ptr<Compaction> compaction(versions_->PickCompaction());
		if (!compaction)
		{
			return;
		}

#ifdef PRISM_RUNTIME_METRICS
		const auto level_start = std::chrono::steady_clock::now();
#endif
		const bool trivial = compaction->IsTrivialMove();
#ifdef PRISM_RUNTIME_METRICS
		if (trivial)
			RuntimeMetrics::Instance().compaction_trivial_move_count.fetch_add(1, std::memory_order_relaxed);
#endif
		Status s = RunMergeLocked(std::move(compaction), stop_token, trivial);
		if (merge_job_ && merge_job_->ready)
			merge_job_->DeferLocked(guard);
#ifdef PRISM_RUNTIME_METRICS
		const uint64_t level_us = ElapsedUs(level_start);
		auto& metrics = RuntimeMetrics::Instance();
		metrics.compaction_level_count.fetch_add(1, std::memory_order_relaxed);
		metrics.compaction_level_total_us.fetch_add(level_us, std::memory_order_relaxed);
		RecordMax(metrics.compaction_level_max_us, level_us);
#endif
		if (!s.ok())
		{
			RecordBackgroundError(s);
		}
	}

	void DBImpl::MaybeScheduleCompaction() { compaction_controller_->ScheduleIfNeeded(); }

	Result<DBImpl::WriteRoom> DBImpl::MakeRoomForWrite(WriteAttempt attempt)
	{
		if (shutting_down_.load(std::memory_order_acquire))
			return std::unexpected(Status::Shutdown());
		if (compaction_controller_ && compaction_controller_->StopRequested())
			return std::unexpected(
			    shutting_down_.load(std::memory_order_acquire) ? Status::Shutdown() : Status::IOError("background compaction stopped"));
		if (!bg_error_.ok())
			return std::unexpected(bg_error_);
		if (!log_file_guard_ || !log_file_guard_->writer() || !log_file_guard_->file())
			return std::unexpected(Status::InvalidArgument("log file not open"));

		const auto l0 = versions_->current()->files(0).size();
		if (attempt == WriteAttempt::Initial && l0 >= config::kL0_SlowdownWritesTrigger)
			return WriteRoom::Slowdown;
		if (l0 >= config::kL0_StopWritesTrigger)
			return WriteRoom::Level0;
		// Only a rotation needs the immutable slot. Keep accepting whole
		// groups into the current WAL and mutable table while the old one flushes.
		if (mem_->ApproximateMemoryUsage() <= options_.write_buffer_size)
			return WriteRoom::Ready;
		if (imm_)
			return WriteRoom::Immutable;
		return spare_log_number_ && !spare_log_ ? WriteRoom::PreparingLog : WriteRoom::Rotate;
	}

	void DBImpl::DeferWriteLocked(
	    std::vector<WriteRequestState*> group, WriteRoom reason, WriteAttempt attempt, std::chrono::microseconds delay)
	{
		// Keep group_in_flight_ and its drain guard across every handoff. Only
		// rotation may create/close files, so recheck and plan it on blocking I/O.
		if (reason == WriteRoom::Rotate)
		{
			runtime_->BlockingIoExecutor().Submit(
			    [this, group = std::move(group)]() mutable { write_coordinator_->PlanGroup(std::move(group), WriteAttempt::Rotate); });
			return;
		}

		// At most one timer per group. L0 slowdown takes priority over pacing.
		if (reason == WriteRoom::Slowdown)
			delay = std::chrono::milliseconds(1);
		const bool timed = delay.count() > 0;
		assert(timed == (reason == WriteRoom::Pace || reason == WriteRoom::Slowdown));
		const auto next = timed || attempt != WriteAttempt::Initial ? WriteAttempt::AfterDelay : WriteAttempt::Initial;
#ifdef PRISM_RUNTIME_METRICS
		auto record_wait = [this, reason, start = std::chrono::steady_clock::now()] {
			const auto us = ElapsedUs(start);
			auto& metrics = RuntimeMetrics::Instance();
			if (reason != WriteRoom::Pace && reason != WriteRoom::Slowdown)
				metrics.write_retry_dispatch_total_us.fetch_add(ElapsedUs(writer_retry_posted_at_), std::memory_order_relaxed);
			if (reason == WriteRoom::Slowdown)
			{
				metrics.write_slowdown_total_us.fetch_add(us, std::memory_order_relaxed);
				metrics.write_slowdown_count.fetch_add(1, std::memory_order_relaxed);
			}
			else if (reason == WriteRoom::Pace)
			{
				metrics.write_pacing_total_us.fetch_add(us, std::memory_order_relaxed);
				metrics.write_pacing_count.fetch_add(1, std::memory_order_relaxed);
			}
			else if (reason == WriteRoom::Immutable)
			{
				metrics.write_imm_wait_total_us.fetch_add(us, std::memory_order_relaxed);
				metrics.write_imm_wait_count.fetch_add(1, std::memory_order_relaxed);
				RecordMax(metrics.write_imm_wait_max_us, us);
			}
			else if (reason == WriteRoom::PreparingLog)
			{
				metrics.write_wal_prepare_wait_total_us.fetch_add(us, std::memory_order_relaxed);
				metrics.write_wal_prepare_wait_count.fetch_add(1, std::memory_order_relaxed);
			}
			else
			{
				metrics.write_l0_wait_total_us.fetch_add(us, std::memory_order_relaxed);
				metrics.write_l0_wait_count.fetch_add(1, std::memory_order_relaxed);
			}
		};
#else
		auto record_wait = [] { };
#endif
		auto retry = [this, group = std::move(group), next, record_wait, refill = reason == WriteRoom::Slowdown]() mutable {
			record_wait();
			if (refill)
				write_coordinator_->RefillAfterSlowdown(group);
			write_coordinator_->PlanGroup(std::move(group), next);
		};
		if (timed)
		{
			runtime_->DbWriteExecutor().SubmitAfter(delay, std::move(retry));
			return;
		}

		// Check and register under the same mutex as flush, errors and shutdown.
		// A notification only queues a recheck, never runs a writer under mutex_.
		assert(!writer_retry_);
		writer_retry_ = std::move(retry);
	}

	void DBImpl::PrepareNextLogLocked()
	{
		assert(!spare_log_ && !spare_log_number_);
		if (shutting_down_.load(std::memory_order_acquire) || !bg_error_.ok())
			return;
		auto guard = operations_.TryEnter(kBackgroundSlot);
		if (!guard)
			return;

		// Reserve before creation so the file cannot collide with compaction.
		// Recovery already permits empty logs above the MANIFEST log floor.
		spare_log_number_ = versions_->NewFileNumber();
		runtime_->BlockingIoExecutor().Submit([this, number = spare_log_number_, guard = std::move(guard)]() mutable {
			auto file = env_->NewWritableFile(LogFileName(dbname_, number));
			auto next = file ? std::make_unique<LogFileGuard>(std::move(*file)) : nullptr;
			{
				std::unique_lock lock(mutex_);
				assert(spare_log_number_ == number && !spare_log_);
				if (next)
					spare_log_ = std::move(next);
				else
				{
					// A speculative failure leaves the active log usable. Let the
					// next rotation try a fresh number and report its own result.
					spare_log_number_ = 0;
#ifdef PRISM_RUNTIME_METRICS
					RuntimeMetrics::Instance().write_wal_prepare_failures.fetch_add(1, std::memory_order_relaxed);
#endif
				}
				if (!imm_ && writer_retry_)
					NotifyBackgroundProgressLocked();
			}
			guard.Reset();
		});
	}

	Result<DBImpl::WriteRoom> DBImpl::RotateMemTable(std::unique_lock<std::shared_mutex>& lock)
	{
#ifdef PRISM_RUNTIME_METRICS
		const auto rotation_start = std::chrono::steady_clock::now();
#endif
		assert(lock.owns_lock() && !imm_ && versions_->PrevLogNumber() == 0);
		assert(runtime_->BlockingIoExecutor().IsCurrentWorker());

		// The previous group has finished its WAL append. The current drain
		// excludes both the next writer and finalization while the mutex is free.
		auto next = std::move(spare_log_);
		const uint64_t new_log_number = next ? std::exchange(spare_log_number_, 0) : versions_->NewFileNumber();
		auto retired = std::move(log_file_guard_);
		lock.unlock();
		if (!next)
		{
			auto file = env_->NewWritableFile(LogFileName(dbname_, new_log_number));
			if (!file)
			{
				lock.lock();
				log_file_guard_ = std::move(retired);
				// Reuse only if no concurrent compaction allocated a later number.
				versions_->ReuseFileNumber(new_log_number);
				return std::unexpected(std::move(file.error()));
			}
			next = std::make_unique<LogFileGuard>(std::move(*file));
		}
#ifdef PRISM_RUNTIME_METRICS
		else
			RuntimeMetrics::Instance().write_wal_prepare_hits.fetch_add(1, std::memory_order_relaxed);
#endif
		auto close_status = retired->Close();
		lock.lock();

		// Close is irreversible. Keep ownership of the replacement even on
		// error so finalization closes it. Never flush a failed retirement.
		log_file_guard_ = std::move(next);
		logfile_number_ = new_log_number;
		if (!close_status.ok())
		{
			RecordBackgroundError(close_status);
			return std::unexpected(std::move(close_status));
		}

		// A background error, stop or shutdown can arrive during either I/O.
		// Recheck before publishing the memtable or reserving any sequence.
		auto room = MakeRoomForWrite(WriteAttempt::Rotate);
		if (!room || *room != WriteRoom::Rotate)
			return room;

		// Submit the speculative open after the triggering append completes.
		// A single blocking worker must remain available for that append.
		prepare_log_on_commit_ = true;
		imm_ = mem_;
		immutable_flush_requested_.store(true, std::memory_order_release);
#ifdef PRISM_RUNTIME_METRICS
		flush_requested_at_ = std::chrono::steady_clock::now();
#endif
		mem_ = new MemTable(internal_comparator_);
		mem_->Ref();
		if (options_.enable_write_pacing)
			flush_pacer_.Begin(FlushPacer::Clock::now(), imm_->ApproximateMemoryUsage(), mem_->ApproximateMemoryUsage());
		InstallSuperVersion();
		MaybeScheduleCompaction();
#ifdef PRISM_RUNTIME_METRICS
		RuntimeMetrics::Instance().write_memtable_rotation_total_us.fetch_add(ElapsedUs(rotation_start), std::memory_order_relaxed);
		RuntimeMetrics::Instance().write_memtable_rotation_count.fetch_add(1, std::memory_order_relaxed);
#endif
		return WriteRoom::Ready;
	}

	Status DBImpl::FlushRecoveryTable()
	{
		std::unique_lock lock(mutex_);
		TableJob job(*this);
		Status s = BuildMemTableLocked(mem_, job);
		if (!s.ok())
		{
			job.DiscardLocked();
			return s;
		}
		if (!job.files.empty())
		{
			const auto& file = job.files.front();
			VersionEdit edit;
			edit.AddFile(0, file.number, file.file_size, file.smallest, file.largest);
			versions_->SetLastSequence(sequence_ - 1);
			s = CommitVersionLocked(edit, &job);
		}
		mem_->Unref();
		mem_ = new MemTable(internal_comparator_);
		mem_->Ref();
		return s;
	}

	Status DBImpl::RecoverLogFiles(const std::vector<uint64_t>& log_numbers)
	{
		struct LogReporter: public log::Reader::Reporter
		{
			Logger* info_log = nullptr;
			const char* fname = "";
			Status* status = nullptr;

			void Corruption(size_t bytes, const Status& s) override
			{
				Log(info_log, "%s: dropping %d bytes; %s", fname, static_cast<int>(bytes), s.ToString().c_str());
				if (status != nullptr && status->ok())
				{
					*status = s;
				}
			}
		};

		for (size_t i = 0; i < log_numbers.size(); ++i)
		{
			const uint64_t log_number = log_numbers[i];

			const std::string fname = LogFileName(dbname_, log_number);
			// SequentialFile* file = nullptr;
			Status s;
			auto file = env_->NewSequentialFile(fname);
			if (!file)
			{
				return file.error();
			}

			Status read_status;
			LogReporter reporter;
			reporter.info_log = options_.info_log;
			reporter.fname = fname.c_str();
			reporter.status = options_.paranoid_checks ? &read_status : nullptr;

			log::Reader reader(file.value().get(), &reporter, true /*verify_checksums*/, 0 /*initial_offset*/);

			std::string scratch;
			Slice record;
			while (reader.ReadRecord(&record, &scratch) && read_status.ok())
			{
				if (record.size() < kHeader)
				{
					reporter.Corruption(record.size(), Status::Corruption("log record too small"));
					continue;
				}

				WriteBatch batch;
				WriteBatchInternal::SetContents(&batch, record);

				const auto base = WriteBatchInternal::Sequence(&batch);
				const auto count = WriteBatchInternal::Count(&batch);

				RecoveryHandler handler(mem_, base);
				s = batch.Iterate(&handler);
				if (!s.ok())
				{
					break;
				}

				const SequenceNumber next = base + count;
				if (next > sequence_)
				{
					sequence_ = next;
				}

				if (mem_->ApproximateMemoryUsage() > options_.write_buffer_size)
				{
					s = FlushRecoveryTable();
					if (!s.ok())
					{
						break;
					}
				}
			}

			if (!s.ok())
			{
				return s;
			}
			if (!read_status.ok())
			{
				return read_status;
			}
			if (options_.paranoid_checks && !reader.status().ok())
			{
				return reader.status();
			}

			// Flush any remaining recovered entries into an sstable and delete this log file.
			if (mem_->ApproximateMemoryUsage() > 0)
			{
				s = FlushRecoveryTable();
				if (!s.ok())
				{
					return s;
				}
			}

			env_->RemoveFile(fname);
		}

		visible_sequence_.store(sequence_ - 1, std::memory_order_release);
		return Status::OK();
	}

	Status DBImpl::Put(const WriteOptions& write_options, const Slice& key, const Slice& value)
	{
		return Write(write_options, WriteBatchInternal::SinglePut(key, value));
	}

	Status DBImpl::Delete(const WriteOptions& write_options, const Slice& key)
	{
		return Write(write_options, WriteBatchInternal::SingleDelete(key));
	}

	// The synchronous and asynchronous drivers share the same snapshot, lookup
	// encoding and table order. Only the async driver retains state across I/O.
	struct DBImpl::PointRead
	{
		PointReadGuard guard;
		std::optional<LookupKey> lookup;
		TableCursor cursor;
		const FileMetaData* first = nullptr;

		// A disengaged result means "continue at first". A tombstone is a
		// terminal NotFound, even if an older table contains the requested key.
		std::optional<Result<std::string>> Probe(DBImpl& db, const ReadOptions& options, const Slice& key)
		{
			guard = db.AcquirePointRead();
			if (!guard.operation)
				return std::unexpected(Status::Shutdown());
			auto* view = guard.view;
			if (view == nullptr)
			{
				return std::unexpected(Status::Corruption("database not initialized"));
			}
			auto snapshot = db.ResolveSnapshotSequence(options.snapshot_handle);
			if (!snapshot)
			{
				return std::unexpected(std::move(snapshot.error()));
			}

			lookup.emplace(key, *snapshot);
			std::string value;
			Status status;
			for (auto* mem : { view->mem, view->imm })
			{
				if (mem == nullptr)
					continue;
				const bool found = mem->Get(*lookup, &value, &status);
				if (!status.ok())
					return std::unexpected(std::move(status));
				if (found)
					return value;
			}

			first = cursor.Next(*view->current, db.internal_comparator_, lookup->internal_key());
			if (first == nullptr)
				return std::unexpected(Status::NotFound(Slice()));
			return std::nullopt;
		}
	};

	Result<std::string> DBImpl::Get(const ReadOptions& read_options, const Slice& key)
	{
		PointRead read;
		if (auto result = read.Probe(*this, read_options, key))
			return std::move(*result);

		const Slice internal_key = read.lookup->internal_key();
		std::string value;
		TableGetState state{ internal_comparator_.user_comparator(), key, &value };
		for (auto* file = read.first; file; file = read.cursor.Next(*read.guard.view->current, internal_comparator_, internal_key))
		{
			Status status = table_cache_->Get(read_options, file->number, file->file_size, internal_key, &state, &SaveValue);
			if (!status.ok())
				return std::unexpected(std::move(status));
			if (state.value_found)
				return value;
		}
		return std::unexpected(Status::NotFound(Slice()));
	}

	void DBImpl::GetAsyncCallback(
	    AsyncRuntime& runtime, ReadOptions read_options, const Slice& key, std::move_only_function<void(Result<std::string>)> completion)
	{
		PointRead read;
		if (auto result = read.Probe(*this, read_options, key))
		{
			// Completion may release the last DB handle, even on an inline hit.
			read.guard = { };
			completion(std::move(*result));
			return;
		}

		struct SearchState
		{
			PointReadGuard guard;
			AsyncRuntime& runtime;
			ReadOptions options;
			TableCursor cursor;
			std::string internal_key;
			std::move_only_function<void(Result<std::string>)> completion;
			std::string value;
			TableGetState table_state{ guard.db->internal_comparator_.user_comparator(), ExtractUserKey(internal_key), &value };

			static void ReadTable(std::unique_ptr<SearchState> self, const FileMetaData* file)
			{
				auto* state = self.get();
				state->guard.db->table_cache_->GetAsyncCallback(state->runtime, state->options, file->number, file->file_size,
				    state->internal_key, &state->table_state, &SaveValue, [self = std::move(self)](Status status) mutable {
					    if (status.ok() && !self->table_state.value_found)
					    {
						    const auto* next
						        = self->cursor.Next(*self->guard.view->current, self->guard.db->internal_comparator_, self->internal_key);
						    if (next != nullptr)
						    {
							    ReadTable(std::move(self), next);
							    return;
						    }
						    status = Status::NotFound(Slice());
					    }

					    auto done = std::move(self->completion);
					    auto value = std::move(self->value);
					    self.reset();
					    if (status.ok())
						    done(std::move(value));
					    else
						    done(std::unexpected(std::move(status)));
				    });
			}
		};

		// LookupKey may point into its own stack buffer. Copy its encoding once
		// and keep the original view pinned until the final table completes.
		auto state = std::make_unique<SearchState>(std::move(read.guard), runtime, std::move(read_options), read.cursor,
		    read.lookup->internal_key().ToString(), std::move(completion));
		SearchState::ReadTable(std::move(state), read.first);
	}

	Status DBImpl::Write(const WriteOptions& write_options, WriteBatch batch)
	{
		return write_coordinator_->SubmitSync(write_options, std::move(batch));
	}

	AsyncWriteOp DBImpl::WriteAsync(const WriteOptions& write_options, WriteBatch batch)
	{
		return write_coordinator_->SubmitAsync(write_options, std::move(batch));
	}

	AsyncWriteOp DBImpl::WriteAsync(
	    const WriteOptions& write_options, WriteBatch batch, void* keep_alive, void (*release_keep_alive)(void*))
	{
		return AsyncWriteOp(*write_coordinator_, keep_alive, release_keep_alive, write_options, std::move(batch));
	}

	std::optional<Status> DBImpl::PlanWriteGroupForCoordinator(
	    std::vector<WriteRequestState*>& requests, WriteBatch* merged, WritePlan* plan, WriteAttempt attempt)
	{
		std::size_t total_count = 0;
		for (WriteRequestState* request : requests)
		{
			total_count += WriteBatchInternal::Count(&request->batch);
		}
		if (total_count == 0)
		{
			return Status::OK();
		}

		{
#ifdef PRISM_RUNTIME_METRICS
			const auto mutex_wait_start = std::chrono::steady_clock::now();
#endif
			std::unique_lock<std::shared_mutex> lock(mutex_);
#ifdef PRISM_RUNTIME_METRICS
			RuntimeMetrics::Instance().write_plan_mutex_wait_total_us.fetch_add(ElapsedUs(mutex_wait_start), std::memory_order_relaxed);
			const auto make_room_start = std::chrono::steady_clock::now();
#endif

			auto room = MakeRoomForWrite(attempt);
			if (attempt == WriteAttempt::Rotate && room && *room == WriteRoom::Rotate)
				room = RotateMemTable(lock);
#ifdef PRISM_RUNTIME_METRICS
			RuntimeMetrics::Instance().write_make_room_total_us.fetch_add(ElapsedUs(make_room_start), std::memory_order_relaxed);
			RuntimeMetrics::Instance().write_plan_mutex_count.fetch_add(1, std::memory_order_relaxed);
			const auto mutex_start = std::chrono::steady_clock::now();
#endif
			if (!room)
				return std::move(room.error());
			if (*room != WriteRoom::Ready)
			{
				DeferWriteLocked(std::move(requests), *room, attempt);
				return std::nullopt;
			}

			if (imm_ && attempt == WriteAttempt::Initial && options_.enable_write_pacing)
			{
				const auto delay = flush_pacer_.Delay(FlushPacer::Clock::now(), mem_->ApproximateMemoryUsage(), options_.write_buffer_size);
				if (delay.count() > 0)
				{
					DeferWriteLocked(std::move(requests), WriteRoom::Pace, attempt, delay);
					return std::nullopt;
				}
			}

			// No sequence or WAL reservation has been made yet.
			if (shutting_down_.load(std::memory_order_acquire))
				return Status::Shutdown();
			SequenceNumber next_sequence = sequence_;
			for (WriteRequestState* request : requests)
			{
				const std::size_t count = WriteBatchInternal::Count(&request->batch);
				if (count == 0)
				{
					continue;
				}
				WriteBatchInternal::SetSequence(&request->batch, next_sequence);
				next_sequence += count;
				merged->Append(request->batch);
			}

			WriteBatchInternal::SetSequence(merged, sequence_);
			sequence_ += total_count;
			versions_->SetLastSequence(sequence_ - 1);
			plan->visible_sequence = sequence_ - 1;
			plan->sync = requests.front()->options.sync;

			plan->writer = log_file_guard_->writer();
			plan->file = log_file_guard_->file();
			plan->CaptureCommitTarget(mem_);
#ifdef PRISM_RUNTIME_METRICS
			RuntimeMetrics::Instance().write_plan_mutex_total_us.fetch_add(ElapsedUs(mutex_start), std::memory_order_relaxed);
#endif
		}

		plan->commit_batch = std::move(*merged);
		return Status::OK();
	}

	void DBImpl::StartWritePlanForCoordinator(const WritePlan& plan, std::function<void(Status)> completion)
	{
		if (plan.writer == nullptr || plan.file == nullptr || async_wal_writer_ == nullptr)
		{
			completion(Status::InvalidArgument("log file not open"));
			return;
		}

		Slice record = WriteBatchInternal::Contents(&plan.commit_batch);
		async_wal_writer_->Write(*plan.file, *plan.writer, record, plan.sync, std::move(completion));
	}

	void DBImpl::RecordWriteFailureForCoordinator(const Status& status)
	{
		std::unique_lock<std::shared_mutex> lock(mutex_);
		RecordBackgroundError(status);
	}

	Status DBImpl::CommitWriteGroupForCoordinator(const WritePlan& plan)
	{
#ifdef PRISM_RUNTIME_METRICS
		const auto commit_start = std::chrono::steady_clock::now();
#endif
		Status apply_status = Status::OK();
		{
#ifdef PRISM_RUNTIME_METRICS
			const auto apply_start = std::chrono::steady_clock::now();
#endif
			if (WriteBatchInternal::Count(&plan.commit_batch) != 0)
			{
#ifdef PRISM_RUNTIME_METRICS
				RuntimeMetrics::Instance().write_apply_batch_iterations_total.fetch_add(1, std::memory_order_relaxed);
#endif
				apply_status = ApplyBatch(plan.commit_batch, plan.commit_target);
			}
#ifdef PRISM_RUNTIME_METRICS
			RuntimeMetrics::Instance().write_apply_total_us.fetch_add(ElapsedUs(apply_start), std::memory_order_relaxed);
			RuntimeMetrics::Instance().write_apply_count.fetch_add(1, std::memory_order_relaxed);
#endif
		}

		if (!apply_status.ok())
		{
			std::unique_lock<std::shared_mutex> lock(mutex_);
			RecordBackgroundError(apply_status);
#ifdef PRISM_RUNTIME_METRICS
			RuntimeMetrics::Instance().write_commit_total_us.fetch_add(ElapsedUs(commit_start), std::memory_order_relaxed);
			RuntimeMetrics::Instance().write_commit_count.fetch_add(1, std::memory_order_relaxed);
#endif
			return apply_status;
		}

		{
#ifdef PRISM_RUNTIME_METRICS
			const auto mutex_start = std::chrono::steady_clock::now();
#endif
			std::unique_lock<std::shared_mutex> lock(mutex_);
			visible_sequence_.store(plan.visible_sequence, std::memory_order_release);
			if (imm_ && options_.enable_write_pacing)
				flush_pacer_.RecordGroup();
			if (std::exchange(prepare_log_on_commit_, false)) [[unlikely]]
				PrepareNextLogLocked();
#ifdef PRISM_RUNTIME_METRICS
			RuntimeMetrics::Instance().write_publish_mutex_total_us.fetch_add(ElapsedUs(mutex_start), std::memory_order_relaxed);
			RuntimeMetrics::Instance().write_publish_mutex_count.fetch_add(1, std::memory_order_relaxed);
#endif
		}
#ifdef PRISM_RUNTIME_METRICS
		RuntimeMetrics::Instance().write_commit_total_us.fetch_add(ElapsedUs(commit_start), std::memory_order_relaxed);
		RuntimeMetrics::Instance().write_commit_count.fetch_add(1, std::memory_order_relaxed);
#endif
		return Status::OK();
	}

	std::unique_ptr<Iterator> DBImpl::NewIterator(const ReadOptions& read_options)
	{
		auto read_guard = AcquirePointRead();
		if (!read_guard.operation)
			return std::unique_ptr<Iterator>(NewErrorIterator(Status::Shutdown()));
		SuperVersion* sv = read_guard.view;
		if (sv == nullptr)
		{
			return std::unique_ptr<Iterator>(NewErrorIterator(Status::Corruption("database not initialized")));
		}
		sv->Ref();

		auto snapshot_result = ResolveSnapshotSequence(read_options.snapshot_handle);
		if (!snapshot_result.has_value())
		{
			sv->Unref();
			return std::unique_ptr<Iterator>(NewErrorIterator(snapshot_result.error()));
		}
		SequenceNumber snapshot = snapshot_result.value();

		std::vector<Iterator*> children;
		children.reserve(2 + kNumLevels);

		children.push_back(sv->mem->NewIterator());
		if (sv->imm != nullptr)
		{
			children.push_back(sv->imm->NewIterator());
		}
		for (int level = 0; level < kNumLevels; ++level)
		{
			for (const FileMetaData* file : sv->current->files(level))
			{
				children.push_back(table_cache_->NewIterator(read_options, file->number, file->file_size));
			}
		}

		Iterator* internal_iter = NewMergingIterator(&internal_comparator_, children.data(), static_cast<int>(children.size()));
		auto iter = std::make_unique<DBIter>(internal_comparator_.user_comparator(), internal_iter, snapshot);
		{
			// Publish the long-lived handle atomically with respect to Close.
			// During construction the point-read guard covers all resources.
			std::lock_guard lock(close_mutex_);
			if (shutting_down_.load(std::memory_order_acquire))
			{
				iter.reset();
				sv->Unref();
				return std::unique_ptr<Iterator>(NewErrorIterator(Status::Shutdown()));
			}
			++active_iterators_;
		}
		iter->RegisterCleanup(
		    [](void* db, void* view) {
			    static_cast<SuperVersion*>(view)->Unref();
			    auto* impl = static_cast<DBImpl*>(db);
			    std::lock_guard lock(impl->close_mutex_);
			    --impl->active_iterators_;
		    },
		    this, sv);
		return iter;
	}

	Snapshot DBImpl::CaptureSnapshot()
	{
		std::lock_guard<std::shared_mutex> lock(mutex_);
		if (shutting_down_.load(std::memory_order_acquire))
			return { };
		const SequenceNumber snapshot_sequence = visible_sequence_.load(std::memory_order_acquire);
		auto node = snapshot_registry_->Register(snapshot_sequence);
		return Snapshot(std::make_shared<SnapshotState>(snapshot_sequence, snapshot_registry_, std::move(node)));
	}

	Result<SequenceNumber> DBImpl::ResolveSnapshotSequence(const std::optional<Snapshot>& snapshot_handle) const
	{
		if (!snapshot_handle.has_value())
		{
			return visible_sequence_.load(std::memory_order_acquire);
		}

		if (!snapshot_handle->state_)
		{
			return std::unexpected(EmptySnapshotHandleStatus());
		}

		if (snapshot_handle->state_->registry.get() != snapshot_registry_.get())
		{
			return std::unexpected(InvalidSnapshotOwnerStatus());
		}

		return snapshot_handle->state_->sequence;
	}

	Version* DBImpl::TEST_CurrentVersion() const
	{
		std::lock_guard<std::shared_mutex> lock(mutex_);
		return versions_->current();
	}

	int DBImpl::TEST_CurrentVersionRefs() const
	{
		std::lock_guard<std::shared_mutex> lock(mutex_);
		int refs = versions_->current()->TEST_Refs();
		SuperVersion* sv = super_version_.load(std::memory_order_acquire);
		if (sv != nullptr && sv->current == versions_->current())
		{
			refs -= 1;
			refs += sv->refs_.load(std::memory_order_acquire) - 1;
		}
		return refs;
	}

	bool DBImpl::TEST_HasImmutableMemTable() const
	{
		std::lock_guard<std::shared_mutex> lock(mutex_);
		return imm_ != nullptr;
	}

	int DBImpl::TEST_NumLevelFiles(int level) const
	{
		std::lock_guard<std::shared_mutex> lock(mutex_);
		if (level < 0 || level >= kNumLevels)
		{
			return 0;
		}
		return static_cast<int>(versions_->current()->files(level).size());
	}

	void DBImpl::TEST_SetBackgroundError(const Status& status)
	{
		std::lock_guard<std::shared_mutex> lock(mutex_);
		bg_error_ = status;
		NotifyBackgroundProgressLocked();
	}

	void DBImpl::TEST_HoldBackgroundCompaction(bool hold)
	{
		std::lock_guard<std::shared_mutex> lock(mutex_);
		hold_background_compaction_ = hold;
		if (!hold)
		{
			NotifyBackgroundProgressLocked();
		}
	}

	int DBImpl::TEST_BackgroundCompactionStartCount() const
	{
		std::shared_lock<std::shared_mutex> lock(mutex_);
		return background_compaction_start_count_;
	}

	void DBImpl::TEST_SignalBackgroundWorkFinished()
	{
		std::lock_guard<std::shared_mutex> lock(mutex_);
		NotifyBackgroundProgressLocked();
	}

	void DBImpl::TEST_ScheduleCompaction()
	{
		std::lock_guard<std::shared_mutex> lock(mutex_);
		MaybeScheduleCompaction();
	}

	uint64_t DBImpl::TEST_NewFileNumber()
	{
		std::lock_guard<std::shared_mutex> lock(mutex_);
		return versions_->NewFileNumber();
	}

	Status DBImpl::TEST_AddFileToVersion(
	    int level, uint64_t number, uint64_t file_size, const InternalKey& smallest, const InternalKey& largest)
	{
		std::lock_guard<std::shared_mutex> lock(mutex_);
		VersionEdit edit;
		edit.AddFile(level, number, file_size, smallest, largest);
		if (installing_version_)
			return Status::Busy("version install in progress");
		Status s = CommitVersionLocked(edit);
		DrainReadyInstallsLocked();
		return s;
	}

	Status DBImpl::TEST_RunPickedCompaction()
	{
		std::unique_lock<std::shared_mutex> lock(mutex_);
		if (merge_job_ || installing_version_)
			return Status::Busy("compaction in progress");
		std::unique_ptr<Compaction> compaction(versions_->PickCompaction());
		if (!compaction)
			return Status::InvalidArgument("no compaction candidate");

		StopSource stop_source;
		return RunMergeLocked(std::move(compaction), stop_source.Token(), false);
	}

	Status DBImpl::TEST_RunBackgroundCompactionOnce()
	{
		std::unique_lock<std::shared_mutex> lock(mutex_);
		StopSource stop_source;
		Operations::Guard guard;
		BackgroundCompaction(stop_source.Token(), imm_ != nullptr, guard);
		return bg_error_;
	}

	SuperVersion* DBImpl::TEST_CurrentSuperVersion() const
	{
		std::lock_guard<std::shared_mutex> lock(mutex_);
		return super_version_.load(std::memory_order_acquire);
	}

	void DBImpl::TEST_RequestCompactionStop()
	{
		std::lock_guard<std::shared_mutex> lock(mutex_);
		if (compaction_controller_ != nullptr)
		{
			compaction_controller_->RequestStop();
		}
		NotifyBackgroundProgressLocked();
	}

	bool DBImpl::TEST_HasInFlightCompaction() const
	{
		std::shared_lock<std::shared_mutex> lock(mutex_);
		return compaction_controller_ != nullptr && compaction_controller_->HasInFlightWork();
	}

	DBImpl* CompactionStateAccess::GetDBImpl(Database& db) { return db.impl_.get(); }

	auto DBImpl::GetCompactionState() const -> CompactionStateSnapshot
	{
		CompactionStateSnapshot snapshot;

		// Snapshot atomics first (lock-free).
		snapshot.compaction_finish_count = background_compaction_finish_count_.load(std::memory_order_acquire);

		// Acquire shared lock for mutex-protected state.
		std::shared_lock<std::shared_mutex> lock(mutex_);

		if (shutting_down_.load(std::memory_order_acquire))
			return snapshot;
		snapshot.compaction_start_count = static_cast<uint64_t>(background_compaction_start_count_);
		snapshot.compaction_in_flight = compaction_controller_ != nullptr && compaction_controller_->HasInFlightWork();
		snapshot.flush_in_flight = imm_ != nullptr;

		// Write-stall is active when L0 file count >= kL0_SlowdownWritesTrigger.
		// This matches the condition checked in MakeRoomForWrite().
		if (versions_ != nullptr)
		{
			const int l0_files = static_cast<int>(versions_->current()->files(0).size());
			snapshot.write_stalled = l0_files >= config::kL0_SlowdownWritesTrigger;
		}

		return snapshot;
	}

	std::vector<FileMetaData> DBImpl::TEST_LevelFilesCopy(int level) const
	{
		std::vector<FileMetaData> files_copy;
		std::lock_guard<std::shared_mutex> lock(mutex_);
		if (level < 0 || level >= kNumLevels)
		{
			return files_copy;
		}
		for (const FileMetaData* file : versions_->current()->files(level))
		{
			files_copy.push_back(*file);
		}
		return files_copy;
	}

	bool DBImpl::TEST_PendingOutputsEmpty() const
	{
		std::lock_guard<std::shared_mutex> lock(mutex_);
		return pending_outputs_.empty();
	}

	size_t DBImpl::TEST_ActiveSnapshotCount() const { return snapshot_registry_->Size(); }

	std::optional<SequenceNumber> DBImpl::GetOldestLiveSnapshotSequence() const { return snapshot_registry_->OldestSequence(); }

	Status DestroyDB(const std::string& dbname, const Options& options)
	{
		Env* env = options.env ? options.env : Env::Default();
		auto filenames = env->GetChildren(dbname);
		if (!filenames.has_value())
		{
			// Ignore error in case directory does not exist
			return Status::OK();
		}
		Status result{ };

		const std::string lockname = LockFileName(dbname);
		auto lock = env->LockFile(lockname);
		if (!lock.has_value())
		{
			return lock.error();
		}
		{
			auto lock_handle = std::move(lock.value());
			uint64_t number;
			FileType type;
			for (size_t i = 0; i < filenames.value().size(); i++)
			{
				if (ParseFileName(filenames.value()[i], &number, &type) && type != FileType::kDBLockFile)
				{ // Lock file will be deleted at end
					Status del = env->RemoveFile(dbname + "/" + filenames.value().at(i));
					if (result.ok() && !del.ok())
					{
						result = del;
					}
				}
			}
			lock_handle.reset();
			env->RemoveFile(lockname);
			env->RemoveDir(dbname); // Ignore error in case dir contains other files
		}
		return result;
	}
}
