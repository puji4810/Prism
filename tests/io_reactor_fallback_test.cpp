#include "../src/io_reactor.h"
#include "../src/async_runtime.h"
#include "../src/runtime_metrics.h"

#include "async_env.h"
#include "coro_task.h"
#include "../src/runtime_metrics.h"
#include "gtest/gtest.h"

#include <algorithm>
#include <array>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstring>
#include <filesystem>
#include <memory>
#include <mutex>
#include <deque>
#include <semaphore>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <fcntl.h>
#include <unistd.h>

using namespace prism;
using namespace prism::tests;
using namespace std::chrono_literals;

namespace
{
	struct ScopedRemoveAll
	{
		explicit ScopedRemoveAll(std::filesystem::path path)
		    : path_(std::move(path))
		{
		}

		~ScopedRemoveAll()
		{
			std::error_code ec;
			std::filesystem::remove_all(path_, ec);
		}

	private:
		std::filesystem::path path_;
	};

	struct ScopedFd
	{
		explicit ScopedFd(int fd)
		    : fd_(fd)
		{
		}

		~ScopedFd()
		{
			if (fd_ >= 0)
			{
				::close(fd_);
			}
		}

		ScopedFd(const ScopedFd&) = delete;
		ScopedFd& operator=(const ScopedFd&) = delete;

		int get() const noexcept { return fd_; }

	private:
		int fd_;
	};

	class InvalidReactor final
	{
	public:
		IoDispatcher::TestReactor Hooks() const
		{
			return {
				.is_valid = [] { return false; },
				.submit_read = [](int, void*, unsigned, off_t, uint64_t) { return false; },
				.submit_write = [](int, const void*, unsigned, off_t, uint64_t) { return false; },
				.submit_noop = [](uint64_t) { return false; },
				.wait_completion = [](uint64_t*, int*) { return 0; },
			};
		}
	};

	class UnsupportedReadReactor final
	{
	public:
		IoDispatcher::TestReactor Hooks()
		{
			return {
				.is_valid = [this] { return true; },
				.submit_read =
				    [this](int, void*, unsigned, off_t, uint64_t) {
				        submit_count_.fetch_add(1, std::memory_order_relaxed);
				        return false;
				    },
				.submit_write =
				    [this](int, const void*, unsigned, off_t, uint64_t) {
				        submit_count_.fetch_add(1, std::memory_order_relaxed);
				        return false;
				    },
				.submit_noop = [](uint64_t) { return false; },
				.wait_completion = [](uint64_t*, int*) { return 0; },
			};
		}

		int submit_count() const noexcept { return submit_count_.load(std::memory_order_relaxed); }

	private:
		std::atomic<int> submit_count_{ 0 };
	};

	class ReverseCompletionReactor final
	{
	public:
		IoDispatcher::TestReactor Hooks()
		{
			return {
				.is_valid = [this] { return true; },
				.submit_read =
				    [this](int, void* buf, unsigned nbytes, off_t, uint64_t user_data) {
				        std::lock_guard lock(mutex_);
				        std::memset(buf, static_cast<int>('0' + user_data), nbytes);
				        completions_.push_back(Completion{ user_data, static_cast<int>(nbytes) });
				        return true;
				    },
				.submit_write =
				    [this](int, const void*, unsigned nbytes, off_t, uint64_t user_data) {
				        std::lock_guard lock(mutex_);
				        completions_.push_back(Completion{ user_data, static_cast<int>(nbytes) });
				        return true;
				    },
				.submit_noop =
				    [this](uint64_t user_data) {
				        std::lock_guard lock(mutex_);
				        completions_.push_back(Completion{ user_data, 0 });
				        return true;
				    },
				.wait_completion =
				    [this](uint64_t* user_data, int* res) {
				        std::lock_guard lock(mutex_);
				        if (completions_.empty())
				        {
					        return 0;
				        }
				        const auto completion = completions_.back();
				        completions_.pop_back();
				        *user_data = completion.user_data;
				        *res = completion.result;
				        return 1;
				    },
			};
		}

	private:
		struct Completion
		{
			uint64_t user_data;
			int result;
		};

		std::mutex mutex_;
		std::vector<Completion> completions_;
	};

	class MemoryRandomAccessFile final: public RandomAccessFile
	{
	public:
		explicit MemoryRandomAccessFile(std::string contents)
		    : contents_(std::move(contents))
		{
		}

		Status Read(uint64_t offset, size_t n, Slice* result, char* scratch) const override
		{
			if (offset >= contents_.size())
			{
				*result = Slice();
				return Status::OK();
			}

			const std::size_t read_size = std::min<std::size_t>(n, contents_.size() - static_cast<std::size_t>(offset));
			std::memcpy(scratch, contents_.data() + offset, read_size);
			*result = Slice(scratch, read_size);
			return Status::OK();
		}

	private:
		std::string contents_;
	};

	class GatedMemoryRandomAccessFile final: public RandomAccessFile
	{
	public:
		explicit GatedMemoryRandomAccessFile(std::string contents)
		    : contents_(std::move(contents))
		{
		}

		Status Read(uint64_t offset, size_t n, Slice* result, char* scratch) const override
		{
			entered_.release();
			release_.acquire();
			if (offset >= contents_.size())
			{
				*result = Slice();
				return Status::OK();
			}

			const std::size_t read_size = std::min<std::size_t>(n, contents_.size() - static_cast<std::size_t>(offset));
			std::memcpy(scratch, contents_.data() + offset, read_size);
			*result = Slice(scratch, read_size);
			return Status::OK();
		}

		bool WaitUntilReadStarted(std::chrono::milliseconds timeout) const { return entered_.try_acquire_for(timeout); }
		void ReleaseRead() const { release_.release(); }

	private:
		std::string contents_;
		mutable std::binary_semaphore entered_{ 0 };
		mutable std::binary_semaphore release_{ 0 };
	};

	Task<bool> ReadAtStringAndReportCpuResume(AsyncRandomAccessFile* async_file, CpuThreadPool* scheduler, std::string contents)
	{
		auto read_result = co_await async_file->ReadAtStringAsync(0, contents.size());
		if (!read_result.has_value() || read_result.value() != contents)
		{
			co_return false;
		}
		co_return scheduler->CaptureContext().IsValid();
	}

	Task<bool> ReadAtSpanAndReportCpuResume(AsyncRandomAccessFile* async_file, CpuThreadPool* scheduler, std::string contents)
	{
		std::vector<std::byte> buffer(contents.size());
		auto read_result = co_await async_file->ReadAtAsync(0, std::span<std::byte>(buffer));
		if (!read_result.has_value())
		{
			co_return false;
		}

		std::string actual(reinterpret_cast<const char*>(buffer.data()), read_result.value());
		if (actual != contents)
		{
			co_return false;
		}
		co_return scheduler->CaptureContext().IsValid();
	}

	std::filesystem::path UniqueTestDir()
	{
		const auto stamp = std::chrono::steady_clock::now().time_since_epoch().count();
		std::filesystem::path name{ "io_reactor_fallback_test-" };
		name += std::to_string(stamp);
		return std::filesystem::temp_directory_path() / name;
	}

	void WriteAll(int fd, std::string_view contents)
	{
		std::size_t written = 0;
		while (written < contents.size())
		{
			const ssize_t result = ::write(fd, contents.data() + written, contents.size() - written);
			ASSERT_GT(result, 0) << std::strerror(errno);
			written += static_cast<std::size_t>(result);
		}
	}

	class IoReactorFallbackTest: public ::testing::Test
	{
	protected:
		void SetUp() override
		{
#ifdef PRISM_RUNTIME_METRICS
			RuntimeMetrics::Instance().Reset();
#endif
		}
	};
}

TEST_F(IoReactorFallbackTest, ProbeReturnsUnavailableWhenIoUringNotSupported)
{
	BlockingExecutor executor;
	IoDispatcher dispatcher(executor, IoCapability::kUnavailable, IoDispatcher::TestReactor{ });

	const std::string contents = "fallback-from-probe";
	const auto test_dir = UniqueTestDir();
	const ScopedRemoveAll cleanup(test_dir);
	ASSERT_FALSE(test_dir.empty());
	ASSERT_TRUE(std::filesystem::create_directories(test_dir) || std::filesystem::exists(test_dir));
	const auto file_path = test_dir / "probe.txt";
	{
		ScopedFd write_fd(::open(file_path.c_str(), O_CREAT | O_TRUNC | O_WRONLY, 0644));
		ASSERT_GE(write_fd.get(), 0) << std::strerror(errno);
		WriteAll(write_fd.get(), contents);
	}

	ScopedFd read_fd(::open(file_path.c_str(), O_RDONLY));
	ASSERT_GE(read_fd.get(), 0) << std::strerror(errno);

	std::array<char, 64> buffer{ };
	std::binary_semaphore done(0);
	std::atomic<uint64_t> user_data{ 0 };
	std::atomic<int> result{ -1 };

	dispatcher.SubmitRead(read_fd.get(), buffer.data(), contents.size(), 0, 7, [&](uint64_t completed_user_data, int completed_result) {
		user_data.store(completed_user_data, std::memory_order_release);
		result.store(completed_result, std::memory_order_release);
		done.release();
	});

	ASSERT_TRUE(done.try_acquire_for(5s));
	EXPECT_EQ(user_data.load(std::memory_order_acquire), 7u);
	EXPECT_EQ(result.load(std::memory_order_acquire), static_cast<int>(contents.size()));
	EXPECT_EQ(std::string_view(buffer.data(), contents.size()), contents);
#ifdef PRISM_RUNTIME_METRICS
	EXPECT_GE(RuntimeMetrics::Instance().fallback_to_blocking_count.load(std::memory_order_relaxed), 1u);
#endif
}

TEST_F(IoReactorFallbackTest, InitFailureRecordsFallbackCounter)
{
	BlockingExecutor executor;
	InvalidReactor reactor_factory;
	IoDispatcher dispatcher(executor, IoCapability::kSupported, reactor_factory.Hooks());
	EXPECT_FALSE(dispatcher.HasReactor());
#ifdef PRISM_RUNTIME_METRICS
	EXPECT_GE(RuntimeMetrics::Instance().fallback_to_blocking_count.load(std::memory_order_relaxed), 1u);
#endif
}

TEST_F(IoReactorFallbackTest, FallbackToBlockingExecutorForReads)
{
	BlockingExecutor executor;
	UnsupportedReadReactor reactor_factory;
	IoDispatcher dispatcher(executor, IoCapability::kSupported, reactor_factory.Hooks());

	const std::string contents = "fallback-from-unsupported-op";
	const auto test_dir = UniqueTestDir();
	const ScopedRemoveAll cleanup(test_dir);
	ASSERT_FALSE(test_dir.empty());
	ASSERT_TRUE(std::filesystem::create_directories(test_dir) || std::filesystem::exists(test_dir));
	const auto file_path = test_dir / "unsupported.txt";
	{
		ScopedFd write_fd(::open(file_path.c_str(), O_CREAT | O_TRUNC | O_WRONLY, 0644));
		ASSERT_GE(write_fd.get(), 0) << std::strerror(errno);
		WriteAll(write_fd.get(), contents);
	}

	ScopedFd read_fd(::open(file_path.c_str(), O_RDONLY));
	ASSERT_GE(read_fd.get(), 0) << std::strerror(errno);

	std::array<char, 64> buffer{ };
	std::binary_semaphore done(0);
	std::atomic<uint64_t> user_data{ 0 };
	std::atomic<int> result{ -1 };

	dispatcher.SubmitRead(read_fd.get(), buffer.data(), contents.size(), 0, 13, [&](uint64_t completed_user_data, int completed_result) {
		user_data.store(completed_user_data, std::memory_order_release);
		result.store(completed_result, std::memory_order_release);
		done.release();
	});

	ASSERT_TRUE(done.try_acquire_for(5s));
	EXPECT_EQ(reactor_factory.submit_count(), 1);
	EXPECT_EQ(user_data.load(std::memory_order_acquire), 13u);
	EXPECT_EQ(result.load(std::memory_order_acquire), static_cast<int>(contents.size()));
	EXPECT_EQ(std::string_view(buffer.data(), contents.size()), contents);
#ifdef PRISM_RUNTIME_METRICS
	EXPECT_GE(RuntimeMetrics::Instance().fallback_to_blocking_count.load(std::memory_order_relaxed), 1u);
#endif
}

TEST_F(IoReactorFallbackTest, FallbackToBlockingExecutorForFsync)
{
	BlockingExecutor executor;
	IoDispatcher dispatcher(executor, IoCapability::kUnavailable, IoDispatcher::TestReactor{ });

	const auto test_dir = UniqueTestDir();
	const ScopedRemoveAll cleanup(test_dir);
	ASSERT_TRUE(std::filesystem::create_directories(test_dir) || std::filesystem::exists(test_dir));

	const auto file_path = test_dir / "fsync-fallback.txt";
	ScopedFd fd(::open(file_path.c_str(), O_CREAT | O_TRUNC | O_RDWR, 0644));
	ASSERT_GE(fd.get(), 0) << std::strerror(errno);
	WriteAll(fd.get(), "fsync-fallback");

	std::binary_semaphore done(0);
	int seen_result = -1;
	dispatcher.SubmitFsync(fd.get(), 123, [&](uint64_t user_data, int result) {
		EXPECT_EQ(user_data, 123u);
		seen_result = result;
		done.release();
	});
	done.acquire();

	EXPECT_EQ(seen_result, 0);
#ifdef PRISM_RUNTIME_METRICS
	EXPECT_GT(RuntimeMetrics::Instance().fallback_to_blocking_count.load(std::memory_order_relaxed), 0u);
#endif
}

TEST_F(IoReactorFallbackTest, ReactorPathSubmitsFsync)
{
	BlockingExecutor executor;

	struct Completion
	{
		uint64_t user_data;
		int result;
	};
	std::mutex mutex;
	std::deque<Completion> completions;
	std::atomic<int> submit_fsync_count{ 0 };

	IoDispatcher::TestReactor reactor{
		.is_valid = [] { return true; },
		.submit_read = [](int, void*, unsigned, off_t, uint64_t) { return false; },
		.submit_write = [](int, const void*, unsigned, off_t, uint64_t) { return false; },
		.submit_noop = [](uint64_t) { return false; },
		.submit_fsync =
		    [&](int, uint64_t user_data) {
		        submit_fsync_count.fetch_add(1, std::memory_order_relaxed);
		        std::lock_guard lock(mutex);
		        completions.push_back(Completion{ user_data, 0 });
		        return true;
		    },
		.wait_completion =
		    [&](uint64_t* user_data, int* res) {
		        std::lock_guard lock(mutex);
		        if (completions.empty())
		        {
			        return 0;
		        }
		        const Completion completion = completions.front();
		        completions.pop_front();
		        *user_data = completion.user_data;
		        *res = completion.result;
		        return 1;
		    },
	};

	IoDispatcher dispatcher(executor, IoCapability::kSupported, std::move(reactor));
	std::binary_semaphore done(0);
	int seen_result = -1;
	dispatcher.SubmitFsync(7, 456, [&](uint64_t user_data, int result) {
		EXPECT_EQ(user_data, 456u);
		seen_result = result;
		done.release();
	});
	done.acquire();

	EXPECT_EQ(seen_result, 0);
	EXPECT_EQ(submit_fsync_count.load(std::memory_order_relaxed), 1);
#ifdef PRISM_RUNTIME_METRICS
	EXPECT_EQ(RuntimeMetrics::Instance().fallback_to_blocking_count.load(std::memory_order_relaxed), 0u);
#endif
}

TEST_F(IoReactorFallbackTest, ReactorPumpDemuxesOutOfOrderCompletions)
{
	BlockingExecutor executor;
	ReverseCompletionReactor reactor_factory;
	IoDispatcher dispatcher(executor, IoCapability::kSupported, reactor_factory.Hooks());

	std::array<char, 4> first{ };
	std::array<char, 4> second{ };
	std::counting_semaphore<2> ready(0);
	std::atomic<int> ready_count{ 0 };
	std::atomic<int> release_count{ 0 };
	std::counting_semaphore<2> release(0);
	std::counting_semaphore<2> completed(0);
	std::atomic<uint64_t> first_user_data{ 0 };
	std::atomic<uint64_t> second_user_data{ 0 };
	std::atomic<int> first_result{ -1 };
	std::atomic<int> second_result{ -1 };

	auto submit = [&](uint64_t user_data, char* buffer, std::atomic<uint64_t>& completed_user_data, std::atomic<int>& completed_result) {
		ready_count.fetch_add(1, std::memory_order_acq_rel);
		ready.release();
		release.acquire();
		dispatcher.SubmitRead(0, buffer, 4, 0, user_data, [&](uint64_t callback_user_data, int callback_result) {
			completed_user_data.store(callback_user_data, std::memory_order_release);
			completed_result.store(callback_result, std::memory_order_release);
			completed.release();
		});
		release_count.fetch_add(1, std::memory_order_acq_rel);
	};

	std::jthread first_thread(submit, 1, first.data(), std::ref(first_user_data), std::ref(first_result));
	std::jthread second_thread(submit, 2, second.data(), std::ref(second_user_data), std::ref(second_result));

	ready.acquire();
	ready.acquire();
	release.release();
	release.release();

	while (release_count.load(std::memory_order_acquire) != 2)
	{
		std::this_thread::yield();
	}
	ASSERT_TRUE(completed.try_acquire_for(5s));
	ASSERT_TRUE(completed.try_acquire_for(5s));

	EXPECT_EQ(first_user_data.load(std::memory_order_acquire), 1u);
	EXPECT_EQ(second_user_data.load(std::memory_order_acquire), 2u);
	EXPECT_EQ(first_result.load(std::memory_order_acquire), 4);
	EXPECT_EQ(second_result.load(std::memory_order_acquire), 4);
	EXPECT_FALSE(std::string_view(first.data(), first.size()).empty());
	EXPECT_FALSE(std::string_view(second.data(), second.size()).empty());
}

TEST_F(IoReactorFallbackTest, ReadCallbacksProgressWithEveryCpuWorkerOccupied)
{
	std::counting_semaphore<2> started(0), release(0);
	std::binary_semaphore done(0);
	std::atomic<int> completed{ 0 };
	std::array<std::byte, 2> dst{ };
	auto file = std::make_shared<MemoryRandomAccessFile>("ab");
	CpuThreadPool cpu(2);
	AsyncRuntime runtime(cpu, { .blocking_io_threads = 1 });
	AsyncRandomAccessFile reader(runtime, file);

	for (int i = 0; i < 2; ++i)
		cpu.Submit([&] {
			started.release();
			release.acquire();
		});
	const bool held = started.try_acquire_for(2s) && started.try_acquire_for(2s);
	auto check = [&](std::size_t expected) {
		return [&, expected](Result<std::size_t> bytes) {
			EXPECT_TRUE(runtime.BlockingIoExecutor().IsCurrentWorker());
			EXPECT_TRUE(bytes && *bytes == expected);
			if (++completed == 4)
				done.release();
		};
	};
	reader.ReadAtAsyncCallback(0, std::span(dst).first(1), check(1));
	ReadAtAsyncCallback(runtime, *file, 1, std::span(dst).last(1), check(1));
	reader.ReadAtAsyncCallback(0, { }, check(0));
	ReadAtAsyncCallback(runtime, *file, 0, { }, check(0));

	const bool progressed = done.try_acquire_for(2s);
	release.release(2);
	if (!progressed)
		EXPECT_TRUE(done.try_acquire_for(2s)); // Drain delayed callbacks before tearing down the runtime.
	EXPECT_TRUE(held);
	ASSERT_TRUE(progressed);
	EXPECT_EQ(dst[0], std::byte{ 'a' });
	EXPECT_EQ(dst[1], std::byte{ 'b' });
}

TEST_F(IoReactorFallbackTest, AsyncRandomAccessFileFallsBackWhenReactorUnavailable)
{
	CpuThreadPool scheduler(4);
	AsyncRuntime runtime(scheduler);

	const std::string contents = "fallback-async-random-read";
	AsyncRandomAccessFile async_file(runtime, std::make_shared<MemoryRandomAccessFile>(contents));

	auto task = [&]() -> Task<std::string> {
		auto read_result = co_await async_file.ReadAtStringAsync(0, contents.size());
		if (!read_result.has_value())
		{
			co_return std::string{ };
		}
		co_return read_result.value();
	}();

	EXPECT_EQ(task.SyncWait(), contents);
#ifdef PRISM_RUNTIME_METRICS
	EXPECT_EQ(RuntimeMetrics::Instance().fallback_to_blocking_count.load(std::memory_order_relaxed), 0u);
#endif
}

TEST_F(IoReactorFallbackTest, AsyncRandomAccessFileFallbackResumesOnCpuExecutor)
{
	CpuThreadPool scheduler(4);
	AsyncRuntime runtime(scheduler);

	const std::string contents = "fallback-resumes-on-cpu";
	auto file = std::make_shared<GatedMemoryRandomAccessFile>(contents);
	AsyncRandomAccessFile async_file(runtime, file);

	auto task = ReadAtStringAndReportCpuResume(&async_file, &scheduler, contents);

	ASSERT_TRUE(file->WaitUntilReadStarted(5s));
	file->ReleaseRead();
	EXPECT_TRUE(task.SyncWait());
}

TEST_F(IoReactorFallbackTest, AsyncRandomAccessFileSpanFallbackResumesOnCpuExecutor)
{
	CpuThreadPool scheduler(4);
	AsyncRuntime runtime(scheduler);

	const std::string contents = "span-fallback-resumes-on-cpu";
	auto file = std::make_shared<GatedMemoryRandomAccessFile>(contents);
	AsyncRandomAccessFile async_file(runtime, file);

	auto task = ReadAtSpanAndReportCpuResume(&async_file, &scheduler, contents);

	ASSERT_TRUE(file->WaitUntilReadStarted(5s));
	file->ReleaseRead();
	EXPECT_TRUE(task.SyncWait());
}

TEST_F(IoReactorFallbackTest, AsyncEnvFactoryAndMetadataOpsRouteThroughUnifiedBackendSelect)
{
	CpuThreadPool scheduler(4);
	AsyncRuntime runtime(scheduler);

	Env* env = Env::Default();
	ASSERT_NE(env, nullptr);
	const auto test_dir = UniqueTestDir();
	const ScopedRemoveAll cleanup(test_dir);
	ASSERT_TRUE(std::filesystem::create_directories(test_dir) || std::filesystem::exists(test_dir));

	AsyncEnv async_env(runtime, env);
	const std::string subdir = (test_dir / "nested").string();
	const std::string file_path = (test_dir / "backend_select.txt").string();
	const std::string payload = "factory-metadata-routing";

	auto task = [](AsyncEnv* p_async_env, std::string subdir, std::string file_path, std::string payload) -> Task<void> {
		auto s = co_await p_async_env->CreateDirAsync(subdir);
		EXPECT_TRUE(s.ok()) << s.ToString();

		auto writable = co_await p_async_env->NewWritableFileAsync(file_path);
		EXPECT_TRUE(writable.has_value()) << writable.error().ToString();
		if (!writable.has_value())
		{
			co_return;
		}
		auto wf = std::move(writable.value());

		s = co_await wf.AppendAsync(payload);
		EXPECT_TRUE(s.ok()) << s.ToString();
		s = co_await wf.CloseAsync();
		EXPECT_TRUE(s.ok()) << s.ToString();

		auto size_result = co_await p_async_env->GetFileSizeAsync(file_path);
		EXPECT_TRUE(size_result.has_value()) << size_result.error().ToString();
		if (!size_result.has_value())
		{
			co_return;
		}
		EXPECT_EQ(size_result.value(), payload.size());

		auto appendable = co_await p_async_env->NewAppendableFileAsync(file_path);
		EXPECT_TRUE(appendable.has_value()) << appendable.error().ToString();
		if (!appendable.has_value())
		{
			co_return;
		}
		auto append_file = std::move(appendable.value());

		s = co_await append_file.CloseAsync();
		EXPECT_TRUE(s.ok()) << s.ToString();

		auto random_access = co_await p_async_env->NewRandomAccessFileAsync(file_path);
		EXPECT_TRUE(random_access.has_value()) << random_access.error().ToString();
		if (!random_access.has_value())
		{
			co_return;
		}

		auto read_result = co_await random_access.value().ReadAtStringAsync(0, payload.size());
		EXPECT_TRUE(read_result.has_value()) << read_result.error().ToString();
		if (!read_result.has_value())
		{
			co_return;
		}
		EXPECT_EQ(read_result.value(), payload);

		s = co_await p_async_env->RemoveFileAsync(file_path);
		EXPECT_TRUE(s.ok()) << s.ToString();
	}(&async_env, subdir, file_path, payload);

	task.SyncWait();
}
