#include "async_runtime.h"
#include "db_impl.h"
#include "env.h"
#include "kv_bench_lib.h"

#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <semaphore>
#include <thread>
#include <vector>

namespace prism::bench
{
	namespace
	{
		// Sample the first N WAL creations, including speculative opens.
		// The last rotation can leave one extra unused spare at shutdown.
		class RotationEnv final: public EnvWrapper
		{
		public:
			explicit RotationEnv(std::chrono::microseconds delay)
			    : EnvWrapper(Env::Default())
			    , delay_(delay)
			{
			}

			Result<std::unique_ptr<WritableFile>> NewWritableFile(const std::string& path) override
			{
				if (path.ends_with(".log") && armed.load())
				{
					if (remaining.fetch_sub(1) > 0)
						rotating.release();
					if (delay_.count())
						std::this_thread::sleep_for(delay_);
				}
				return target()->NewWritableFile(path);
			}

			std::atomic<bool> armed{ false };
			std::atomic<int> remaining{ 0 };
			std::counting_semaphore<> rotating{ 0 };

		private:
			std::chrono::microseconds delay_;
		};

		void Run(std::chrono::microseconds delay)
		{
			constexpr int warmup = 8;
			constexpr int samples = 256;
			const auto path = MakeTempDir("rotation");
			RotationEnv env(delay);
			CpuThreadPool pool(4);
			AsyncRuntime runtime(pool);
			Options options;
			options.env = &env;
			options.create_if_missing = true;
			options.write_buffer_size = 16 << 10;
			std::vector<uint64_t> snapshots, writes;
			snapshots.reserve(samples);
			writes.reserve(samples);
			{
				auto db = DBImpl::OpenInternal(options, path, &runtime).value();
				// Each Put leaves a full mutable table for the next Put.
				const std::string value(32 << 10, 'x');
				if (!db->Put("key", value).ok())
					std::abort();
				std::jthread client([&] {
					for (int i = -warmup; i < samples; ++i)
					{
						if (!env.rotating.try_acquire_for(std::chrono::seconds(10)))
							std::abort();
						const auto start = NowNs();
						auto snapshot = db->CaptureSnapshot();
						const auto elapsed = NowNs() - start;
						if (i >= 0)
							snapshots.push_back(elapsed);
					}
				});
				env.remaining = warmup + samples;
				env.armed = true;
				for (int i = -warmup; i < samples; ++i)
				{
					const auto start = NowNs();
					auto status = db->Put("key", value);
					const auto elapsed = NowNs() - start;
					if (!status.ok())
					{
						std::fprintf(stderr, "%s\n", status.ToString().c_str());
						std::abort();
					}
					if (i >= 0)
						writes.push_back(elapsed);
				}
				client.join();
				if (env.rotating.try_acquire() || db->Get("key").value() != value)
					std::abort();
			}
			std::filesystem::remove_all(path);
			std::printf("%lld,%d,%.3f,%.3f,%.3f,%.3f\n", static_cast<long long>(delay.count()), samples,
			    PercentileNs(snapshots, .50) / 1000., PercentileNs(snapshots, .99) / 1000., PercentileNs(writes, .50) / 1000.,
			    PercentileNs(writes, .99) / 1000.);
		}
	}
}

int main()
{
	std::puts("delay_us,samples,snapshot_p50_us,snapshot_p99_us,put_p50_us,put_p99_us");
	prism::bench::Run(std::chrono::microseconds(0));
	prism::bench::Run(std::chrono::microseconds(1000));
}
