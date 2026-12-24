#ifndef PRISM_ASYNC_DB_H
#define PRISM_ASYNC_DB_H

#include "async_write_op.h"
#include "async_op.h"
#include "options.h"
#include "result.h"
#include "status.h"
#include "write_batch.h"

#include <chrono>
#include <cstddef>
#include <exception>
#include <optional>
#include <coroutine>
#include <memory>
#include <string>

namespace prism
{
	class Database;
	class AsyncRuntime;

	class AsyncGetOp;
	class AsyncCloseOp;
	class DBImpl;

	// AsyncDB: Asynchronous wrapper around the database handle.
	//
	// Design:
	// - Wraps the synchronous Database handle behind private shared async state.
	// - Point reads probe memory inline on the caller or CPU pool. Reads
	//   starting on runtime-owned workers first transfer to the CPU pool.
	//   Cold opens and block reads use the runtime's I/O facilities. Writes
	//   enqueue on DBImpl's WriteCoordinator through AsyncWriteOp.
	// - Provides a clean coroutine-based API (AsyncOp).
	// - Snapshot uses the same cheap-copy Snapshot handle as the sync API.
	//
	// Thread Safety:
	// - Multiple concurrent async operations are safe.
	// - The supplied AsyncRuntime must outlive AsyncDB and all awaiting AsyncOps.
	class AsyncDB
	{
	public:
		~AsyncDB();

		AsyncDB(const AsyncDB&) = delete;
		AsyncDB& operator=(const AsyncDB&) = delete;
		AsyncDB(AsyncDB&& other) noexcept;
		AsyncDB& operator=(AsyncDB&& other) noexcept;

		// Opens a database asynchronously and returns a by-value handle.
		// The AsyncDB handle is move-only; outstanding operations pin internal state.
		static AsyncOp<Result<AsyncDB>> OpenAsync(AsyncRuntime& runtime, const Options& options, std::string dbname);

		// Starts at co_await. Concurrent callers join the same close.
		AsyncCloseOp CloseAsync();

		AsyncWriteOp PutAsync(const WriteOptions& options, std::string key, std::string value);

		AsyncGetOp GetAsync(ReadOptions options, std::string key);
		AsyncWriteOp DeleteAsync(const WriteOptions& options, std::string key);
		AsyncWriteOp WriteAsync(const WriteOptions& options, WriteBatch batch);
		// Captures a cheap-copy Snapshot handle that can be stored by value in
		// the snapshot_handle field on ReadOptions for later async reads.
		// Returns an empty handle once shutdown starts.
		Snapshot CaptureSnapshot();

	private:
		friend class AsyncGetOp;
		friend struct CompactionStateAccess;

		struct SharedState;

		AsyncDB(SharedState* state);

		SharedState* state_ = nullptr;
	};

	class AsyncCloseOp
	{
	public:
		AsyncCloseOp ResumeOn(ResumeTarget target) && noexcept
		{
			target_ = target;
			return std::move(*this);
		}

		AsyncCloseOp(AsyncCloseOp&&) noexcept = default;
		AsyncCloseOp& operator=(AsyncCloseOp&&) noexcept = default;
		AsyncCloseOp(const AsyncCloseOp&) = delete;
		AsyncCloseOp& operator=(const AsyncCloseOp&) = delete;

		struct Awaiter
		{
			std::shared_ptr<DBImpl> db;
			Status result;
			Continuation continuation;
			bool await_ready() const noexcept { return false; }
			bool await_suspend(std::coroutine_handle<> handle);
			Status await_resume() { return std::move(result); }
		};

		Awaiter operator co_await() && noexcept { return { std::move(db_), {}, Continuation(target_) }; }

	private:
		friend class AsyncDB;
		explicit AsyncCloseOp(std::shared_ptr<DBImpl> db) : db_(std::move(db)) {}
		std::shared_ptr<DBImpl> db_;
		ResumeTarget target_;
	};

	// The request pins the DB as soon as GetAsync returns. The snapshot and
	// data are read lazily at co_await, even if the AsyncDB handle is gone.
	class AsyncGetOp
	{
	public:
		AsyncGetOp ResumeOn(ResumeTarget target) && noexcept
		{
			target_ = target;
			return std::move(*this);
		}

		struct Awaiter;
		AsyncGetOp(AsyncGetOp&&) noexcept = default;
		AsyncGetOp& operator=(AsyncGetOp&&) noexcept = default;
		AsyncGetOp(const AsyncGetOp&) = delete;
		AsyncGetOp& operator=(const AsyncGetOp&) = delete;
		Awaiter operator co_await() && noexcept;

	private:
		friend class AsyncDB;
		struct ReleaseRead
		{
			std::size_t shard;
			void operator()(AsyncDB::SharedState* owner) const noexcept;
		};

		AsyncGetOp(AsyncDB::SharedState* owner, ReadOptions options, std::string key);
		std::unique_ptr<AsyncDB::SharedState, ReleaseRead> owner_;
		ReadOptions options_;
		std::string key_;
		ResumeTarget target_;
	};

	// The coroutine frame owns the result and handshake. As with AsyncOp,
	// the awaiting coroutine must stay alive until the operation completes.
	struct AsyncGetOp::Awaiter
	{
		explicit Awaiter(AsyncGetOp&& request) noexcept;
		bool await_ready() const noexcept { return false; }
		bool await_suspend(std::coroutine_handle<> handle);
		Result<std::string> await_resume();

	private:
		void Run();
		void Finish();

		AsyncGetOp request_;
		std::optional<Result<std::string>> result_;
		std::exception_ptr exception_;
		Continuation continuation_;
		std::chrono::steady_clock::time_point start_; // Used only by runtime metrics.
	};
}

#endif
