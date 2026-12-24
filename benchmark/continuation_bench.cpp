#include "async_runtime.h"
#include "asyncdb.h"
#include "db_impl.h"
#include "kv_bench_lib.h"
#ifdef PRISM_RUNTIME_METRICS
#include "runtime_metrics.h"
#include <cinttypes>
#endif

#include <algorithm>
#include <charconv>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <optional>
#include <string_view>
#include <thread>
#include <vector>

namespace prism::bench
{
	namespace
	{
		struct Client
		{
			std::vector<uint64_t> latency;
			uint64_t first = 0;
			uint64_t finish = 0;
		};

		struct Workload
		{
			std::string_view mode;
			std::string_view pattern;
			std::vector<std::string> keys;
			std::string value = MakeValue(100);

			// Build the key stream before timing. Clients interleave a single
			// sequence, with disjoint ranges for warm-up and every later round.
			Workload(std::string_view mode, std::string_view pattern, size_t count)
			    : mode(mode)
			    , pattern(pattern)
			{
				if (pattern == "hot")
				{
					keys = MakeKeys(1, 4096).front();
					return;
				}
				keys.reserve(count);
				for (uint64_t i = 0; i < count; ++i)
				{
					const uint64_t key = pattern == "spread" ? i * 0x9e3779b97f4a7c15ULL : i;
					char buf[17];
					std::snprintf(buf, sizeof(buf), "%016llx", static_cast<unsigned long long>(key));
					keys.emplace_back(buf);
				}
			}
		};

		Detached Open(AsyncRuntime& runtime, std::string path, size_t buffer_bytes, std::optional<AsyncDB>& db, DoneState& done)
		{
			Options options;
			options.create_if_missing = true;
			options.write_buffer_size = buffer_bytes;
			auto opened = co_await AsyncDB::OpenAsync(runtime, options, std::move(path));
			if (!opened)
			{
				std::fprintf(stderr, "%s\n", opened.error().ToString().c_str());
				std::exit(1);
			}
			db.emplace(std::move(*opened));
			done.NotifyDone();
		}

		// A closed-loop client starts its next operation immediately after the
		// continuation runs. Keep the initial queue wait separate from op latency.
		Detached RunClient(AsyncDB& db, const Workload& work, StartGate& gate, DoneState& done, Client& client, size_t index, size_t stride)
		{
			const bool read = work.mode == "read";
			const bool busy = work.mode == "work";
			WriteOptions options;
			options.sync = work.mode == "sync";
			co_await gate;
			for (auto& elapsed : client.latency)
			{
				const auto& key = work.keys[index % work.keys.size()];
				index += stride;
				const auto start = NowNs();
				if (read)
				{
					auto result = co_await db.GetAsync({ }, key);
					if (!result || *result != work.value)
						std::abort();
				}
				else
				{
					auto status = co_await db.PutAsync(options, key, work.value);
					if (!status.ok())
						std::abort();
				}
				const auto end = NowNs();
				elapsed = end - start;
				if (!client.first)
					client.first = end;
				if (busy)
				{
					// Simulate 5 us of application work in the continuation.
					while (NowNs() - end < 5000)
					{
					}
				}
			}
			client.finish = NowNs();
			done.NotifyDone();
		}

		void Round(AsyncDB& db, CpuThreadPool& pool, const Workload& work, int clients, int ops, int round)
		{
			std::vector<Client> results(clients);
			StartGate gate;
			DoneState done(clients);
			for (int i = 0; i < clients; ++i)
			{
				results[i].latency.resize(ops);
				const bool hot = work.pattern == "hot";
				const size_t first = hot ? static_cast<size_t>(i) * 131 : static_cast<size_t>(round) * clients * ops + i;
				RunClient(db, work, gate, done, results[i], first, hot ? 1 : clients);
			}
			const auto start = NowNs();
			gate.Open(pool);
			done.done.acquire();
			if (round == 0)
				return;

			std::vector<uint64_t> latency, first;
			uint64_t end = start;
			latency.reserve(static_cast<size_t>(clients) * ops);
			for (const auto& client : results)
			{
				end = std::max(end, client.finish);
				first.push_back(client.first - start);
				latency.insert(latency.end(), client.latency.begin(), client.latency.end());
			}
			std::sort(latency.begin(), latency.end());
			auto us = [&](double q) { return latency[static_cast<size_t>(q * (latency.size() - 1))] / 1000.0; };
			std::printf("%d,%.0f,%.3f,%.3f,%.3f,%.3f,%.3f,%.3f\n", round, latency.size() * 1e9 / (end - start), us(.50), us(.99), us(.999),
			    us(.9999), PercentileNs(first, .95) / 1000.0, (end - start) / 1000.0);
		}

		bool Positive(std::string_view text, int& value)
		{
			const auto end = text.data() + text.size();
			const auto parsed = std::from_chars(text.data(), end, value);
			return parsed.ec == std::errc() && parsed.ptr == end && value > 0;
		}
	}
}

int main(int argc, char** argv)
{
	using namespace prism;
	using namespace prism::bench;
	int clients, ops, rounds;
	int buffer_kib = 128 * 1024;
	const std::string_view mode = argc > 1 ? argv[1] : "";
	const std::string_view lane = argc > 6 ? argv[6] : "shared";
	const std::string_view pattern = argc > 7 ? argv[7] : "hot";
	if (argc < 5 || argc > 8 || (mode != "read" && mode != "write" && mode != "work" && mode != "sync")
	    || (lane != "shared" && lane != "parallel") || (pattern != "hot" && pattern != "sequential" && pattern != "spread")
	    || (mode == "read" && pattern != "hot") || !Positive(argv[2], clients) || !Positive(argv[3], ops) || !Positive(argv[4], rounds)
	    || (argc >= 6 && !Positive(argv[5], buffer_kib)))
	{
		std::fprintf(stderr,
		    "Usage: %s read|write|work|sync clients ops_per_client rounds [write_buffer_kib [shared|parallel [hot|sequential|spread]]]\n",
		    argv[0]);
		return 2;
	}
	const Workload work(mode, pattern, (size_t(rounds) + 1) * clients * ops);
	const auto path = MakeTempDir("continuation");
	{
		CpuThreadPool pool(4);
		AsyncRuntime runtime(pool, { .enable_parallel_flush = lane == "parallel" });
		std::optional<AsyncDB> db;
		DoneState ready(1);
		Open(runtime, path, static_cast<size_t>(buffer_kib) * 1024, db, ready);
		ready.done.acquire();
		if (mode == "read")
		{
			WriteBatch batch;
			for (const auto& key : work.keys)
				batch.Put(key, work.value);
			if (!CompactionStateAccess::GetDatabase(*db).Write(std::move(batch)).ok())
				std::abort();
		}
		std::fprintf(stderr, "reactor=%d\n", runtime.Io().HasReactor());
		std::puts("round,ops_s,p50_us,p99_us,p999_us,p9999_us,first_p95_us,elapsed_us");
		for (int round = 0; round <= rounds; ++round)
			Round(*db, pool, work, clients, ops, round);
		if (argc > 6)
		{
			auto* impl = CompactionStateAccess::GetDBImpl(CompactionStateAccess::GetDatabase(*db));
			const auto start = NowNs();
			while (impl->GetCompactionState().compaction_in_flight)
			{
				if (NowNs() - start > 60'000'000'000ULL)
					std::abort();
				std::this_thread::sleep_for(std::chrono::microseconds(50));
			}
			std::fprintf(stderr, "lanes=%zu drain_us=%.3f l0=%d\n", runtime.LaneThreadCount(), (NowNs() - start) / 1000.0,
			    impl->TEST_NumLevelFiles(0));
		}
#ifdef PRISM_RUNTIME_METRICS
		const auto& m = RuntimeMetrics::Instance();
		if (argc > 6)
		{
			std::fprintf(stderr,
			    "flush_queue_us=%" PRIu64 " flush_queue_max_us=%" PRIu64 " build_us=%" PRIu64 " sst_sync_us=%" PRIu64 " overlap=%" PRIu64
			    " flush_deferred=%" PRIu64 " merge_deferred=%" PRIu64 " flush_ready_us=%" PRIu64 " merge_ready_us=%" PRIu64
			    " dir_sync_us=%" PRIu64 " manifest_sync_us=%" PRIu64 " retry_us=%" PRIu64 " peak_l0=%" PRIu64 "\n",
			    m.flush_queue_total_us.load(), m.flush_queue_max_us.load(), m.flush_build_total_us.load(), m.flush_sst_sync_total_us.load(),
			    m.flush_during_merge_count.load(), m.flush_deferred_count.load(), m.merge_deferred_count.load(),
			    m.flush_ready_wait_total_us.load(), m.merge_ready_wait_total_us.load(), m.manifest_dir_sync_total_us.load(),
			    m.manifest_file_sync_total_us.load(), m.write_retry_dispatch_total_us.load(), m.peak_l0_files.load());
		}
		std::fprintf(stderr,
		    "groups=%" PRIu64 " slowdowns=%" PRIu64 " refills=%" PRIu64 " added_requests=%" PRIu64 " added_bytes=%" PRIu64 "\n",
		    m.write_groups_completed.load(), m.write_slowdown_count.load(), m.write_refill_count.load(), m.write_refill_requests.load(),
		    m.write_refill_bytes.load());
		std::fprintf(stderr,
		    "rotations=%" PRIu64 " imm_waits=%" PRIu64 " imm_us=%" PRIu64 " slowdown_us=%" PRIu64 " l0_stop_us=%" PRIu64
		    " pacing_us=%" PRIu64 " pacing_count=%" PRIu64 " prepare_us=%" PRIu64 "\n",
		    m.write_memtable_rotation_count.load(), m.write_imm_wait_count.load(), m.write_imm_wait_total_us.load(),
		    m.write_slowdown_total_us.load(), m.write_l0_wait_total_us.load(), m.write_pacing_total_us.load(), m.write_pacing_count.load(),
		    m.write_wal_prepare_wait_total_us.load());
#endif
	}
	std::filesystem::remove_all(path);
}
