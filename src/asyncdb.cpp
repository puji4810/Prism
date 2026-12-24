#include "asyncdb.h"

#include "db.h"
#include "db_impl.h"
#include "result.h"
#include "async_runtime.h"
#include "runtime_metrics.h"
#include "status.h"
#include "write_batch_internal.h"

#include <array>
#include <atomic>
#include <cassert>
#include <chrono>
#include <cstdint>
#include <optional>
#include <utility>

namespace prism
{
	struct AsyncDB::SharedState
	{
		static constexpr std::size_t kReadRefShardCount = 64;
		static constexpr uint32_t kReadRefReleased = uint32_t{ 1 } << 31;
		static constexpr uint32_t kReadRefCountMask = kReadRefReleased - 1;

		struct alignas(64) ReadRefShard
		{
			std::atomic<uint32_t> state{ 0 };
		};

		SharedState(AsyncRuntime& runtime, Database db)
		    : runtime_(&runtime)
		    , db_(std::move(db))
		{
		}

		void Ref() { refs_.fetch_add(1, std::memory_order_relaxed); }

		void Unref()
		{
			if (refs_.fetch_sub(1, std::memory_order_acq_rel) == 1)
			{
				delete this;
			}
		}

		std::size_t RefOperation()
		{
			static std::atomic<std::size_t> next_shard{ 0 };
			static thread_local const std::size_t shard_index = next_shard.fetch_add(1, std::memory_order_relaxed) % kReadRefShardCount;
			const uint32_t previous = read_refs_[shard_index].state.fetch_add(1, std::memory_order_relaxed);
			assert((previous & kReadRefReleased) == 0);
			assert((previous & kReadRefCountMask) != kReadRefCountMask);
			return shard_index;
		}

		void UnrefOperation(std::size_t shard_index)
		{
			// Only the last read of a sealed shard releases its pin. Do not
			// touch the owner after dropping a reference to an open shard.
			const auto previous = read_refs_[shard_index].state.fetch_sub(1, std::memory_order_acq_rel);
			assert((previous & kReadRefCountMask) > 0);
			if (previous == kReadRefReleased + 1)
				Unref();
		}

		void ReleaseOwner()
		{
			for (auto& shard : read_refs_)
			{
				if (shard.state.fetch_or(kReadRefReleased, std::memory_order_acq_rel) == 0)
					Unref();
			}
			Unref();
		}

		std::atomic<uint32_t> refs_{ static_cast<uint32_t>(1 + kReadRefShardCount) };
		std::array<ReadRefShard, kReadRefShardCount> read_refs_;
		AsyncRuntime* runtime_;
		Database db_;
	};

	AsyncGetOp::AsyncGetOp(AsyncDB::SharedState* owner, ReadOptions options, std::string key)
	    : owner_(owner, ReleaseRead{ owner->RefOperation() })
	    , options_(std::move(options))
	    , key_(std::move(key))
	{
	}

	void AsyncGetOp::ReleaseRead::operator()(AsyncDB::SharedState* owner) const noexcept { owner->UnrefOperation(shard); }

	AsyncGetOp::Awaiter AsyncGetOp::operator co_await() && noexcept { return Awaiter(std::move(*this)); }

	AsyncGetOp::Awaiter::Awaiter(AsyncGetOp&& request) noexcept
	    : request_(std::move(request))
	    , continuation_(request_.target_)
	{
	}

	bool AsyncGetOp::Awaiter::await_suspend(std::coroutine_handle<> handle)
	{
#ifdef PRISM_RUNTIME_METRICS
		start_ = std::chrono::steady_clock::now();
#endif
		auto& runtime = *request_.owner_->runtime_;
		const bool dedicated = AsyncRuntime::IsDedicatedWorker();
		continuation_.Start(handle, &runtime.CpuExecutor(), !dedicated);
		if (dedicated)
			runtime.CpuExecutor().Submit([this] { Run(); });
		else
			Run();
		return continuation_.TrySuspend();
	}

	void AsyncGetOp::Awaiter::Run()
	{
		try
		{
			auto& owner = *request_.owner_;
			owner.db_.impl_->GetAsyncCallback(
			    *owner.runtime_, std::move(request_.options_), request_.key_, [this](Result<std::string> result) {
				    result_.emplace(std::move(result));
				    Finish();
			    });
		}
		catch (...)
		{
			exception_ = std::current_exception();
			Finish();
		}
	}

	void AsyncGetOp::Awaiter::Finish()
	{
#ifdef PRISM_RUNTIME_METRICS
		const auto elapsed = std::chrono::steady_clock::now() - start_;
		auto& metrics = RuntimeMetrics::Instance();
		metrics.get_async_db_op_total_us.fetch_add(
		    std::chrono::duration_cast<std::chrono::microseconds>(elapsed).count(), std::memory_order_relaxed);
		metrics.get_async_db_op_count.fetch_add(1, std::memory_order_relaxed);
#endif
		continuation_.Complete();
	}

	Result<std::string> AsyncGetOp::Awaiter::await_resume()
	{
		if (exception_)
			std::rethrow_exception(exception_);
		return std::move(*result_);
	}

	AsyncDB::AsyncDB(SharedState* state)
	    : state_(state)
	{
	}

	AsyncDB::~AsyncDB()
	{
		if (state_ != nullptr)
		{
			state_->ReleaseOwner();
		}
	}

	AsyncDB::AsyncDB(AsyncDB&& other) noexcept
	    : state_(std::exchange(other.state_, nullptr))
	{
	}

	AsyncDB& AsyncDB::operator=(AsyncDB&& other) noexcept
	{
		if (this != &other)
		{
			if (state_ != nullptr)
			{
				state_->ReleaseOwner();
			}
			state_ = std::exchange(other.state_, nullptr);
		}
		return *this;
	}

	AsyncOp<Result<AsyncDB>> AsyncDB::OpenAsync(AsyncRuntime& runtime, const Options& options, std::string dbname)
	{
		return AsyncOp<Result<AsyncDB>>(runtime.BlockingIoExecutor(), [&runtime, options, dbname = std::move(dbname)]() -> Result<AsyncDB> {
			auto impl = DBImpl::OpenInternal(options, dbname, &runtime);
			if (!impl.has_value())
			{
				return std::unexpected(impl.error());
			}
			return AsyncDB(new SharedState(runtime, Database(std::move(impl.value()))));
		});
	}

	AsyncCloseOp AsyncDB::CloseAsync() { return AsyncCloseOp(state_->db_.impl_); }

	bool AsyncCloseOp::Awaiter::await_suspend(std::coroutine_handle<> handle)
	{
		continuation.Start(handle, &db->runtime_->CpuExecutor());
		auto immediate = db->StartClose([this](Status status) {
			result = std::move(status);
			continuation.Complete();
		});
		if (immediate)
		{
			result = std::move(*immediate);
			continuation.Complete();
		}
		return continuation.TrySuspend();
	}

	AsyncWriteOp AsyncDB::PutAsync(const WriteOptions& options, std::string key, std::string value)
	{
		return WriteAsync(options, WriteBatchInternal::SinglePut(key, value));
	}

	AsyncGetOp AsyncDB::GetAsync(ReadOptions options, std::string key) { return AsyncGetOp(state_, std::move(options), std::move(key)); }

	AsyncWriteOp AsyncDB::DeleteAsync(const WriteOptions& options, std::string key)
	{
		return WriteAsync(options, WriteBatchInternal::SingleDelete(key));
	}

	AsyncWriteOp AsyncDB::WriteAsync(const WriteOptions& options, WriteBatch batch)
	{
		SharedState* raw_state = state_;
		raw_state->Ref();
		try
		{
			return raw_state->db_.impl_->WriteAsync(
			    options, std::move(batch), raw_state, [](void* state) { static_cast<SharedState*>(state)->Unref(); });
		}
		catch (...)
		{
			raw_state->Unref();
			throw;
		}
	}

	Snapshot AsyncDB::CaptureSnapshot() { return state_->db_.impl_->CaptureSnapshot(); }

	Database& CompactionStateAccess::GetDatabase(AsyncDB& db) { return db.state_->db_; }
}
