// Linux-only research harness. The regular scheduler is built without these probes.
#include "async_runtime.h"
#include "task_scope.h"

#include <cstdio>
#include <cstdlib>
#include <ctime>
#include <latch>
#include <string_view>
#include <unistd.h>

using namespace std::chrono_literals;
using namespace prism;
using Clock = std::chrono::steady_clock;

namespace prism
{
	struct Probe
	{
		static void Quiesce(CpuThreadPool& p)
		{
			while (p.idle_workers_.load() != p.WorkerCount())
				std::this_thread::yield();
		}

		// The only queued jobs in this experiment are independent children.
		// Never apply this to arbitrary jobs or run them under the shard lock.
		static bool RunOne(CpuThreadPool& p, bool local)
		{
			detail::QueuedJob job;
			for (size_t i = 0; i < p.WorkerCount(); ++i)
			{
				if (local && i != p.current_worker_index_)
					continue;
				if (p.work_threads_[i].TryPop(job))
				{
					job.job();
					return true;
				}
			}
			return false;
		}
	};
}

namespace
{
	struct Pipe
	{
		int fd[2];
		Pipe()
		{
			if (pipe(fd))
				std::abort();
		}
		~Pipe()
		{
			close(fd[0]);
			close(fd[1]);
		}
		void Wait()
		{
			char c;
			if (read(fd[0], &c, 1) != 1)
				std::abort();
		}
		void Release()
		{
			if (write(fd[1], "x", 1) != 1)
				std::abort();
		}
	};

	double Micros(Clock::time_point start) { return std::chrono::duration<double, std::micro>(Clock::now() - start).count(); }

	void Saturated(int n, std::string_view mode)
	{
		std::vector<Pipe> pipes(n);
		std::latch entered(n), queued(n), start_wait(1), posted(n);
		std::binary_semaphore done(0);
		std::atomic<int> children{ }, parents{ };
		auto finish = [&] {
			if (++parents == n)
				done.release();
		};

		// The lane exists only in the isolation experiment.
		std::unique_ptr<BlockingExecutor> lane;
		if (mode == "isolate")
			lane = std::make_unique<BlockingExecutor>(1);
		CpuThreadPool pool(n);
		Probe::Quiesce(pool);
		for (int i = 0; i < n; ++i)
		{
			pool.Submit([&, i] {
				entered.arrive_and_wait();
				pool.Submit([&, i] {
					++children;
					if (mode == "resume")
						pool.Submit(finish);
					else
						pipes[i].Release();
				});
				if (mode == "hint")
					pool.NotifyBeforeBlocking();
				queued.count_down();
				start_wait.wait();
				if (mode == "resume")
					return;
				if (mode == "isolate")
				{
					lane->Submit([&, i] {
						pipes[i].Wait();
						pool.Submit(finish);
					});
					posted.count_down();
					return;
				}
				if (mode == "help")
					Probe::RunOne(pool, true);
				pipes[i].Wait();
				finish();
			});
		}
		queued.wait();
		const auto start = Clock::now();
		start_wait.count_down();
		if (mode == "reserve")
		{
			// Model a single outside helper after 2 ms with no completion.
			std::this_thread::sleep_for(2ms);
			if (!children.load())
				while (Probe::RunOne(pool, false))
				{
				}
		}
		bool ok = done.try_acquire_until(start + 30ms);
		const auto elapsed = Micros(start);
		const int count = children.load();
		if (!ok)
		{
			// Separate cleanup from the measured progress. No detached blocked threads.
			for (auto& p : pipes)
				p.Release();
			done.acquire();
		}
		if (lane)
		{
			// The callback can finish before Submit returns on the CPU thread.
			posted.wait();
			lane.reset();
		}
		std::printf("%s,%d,%d,%.3f\n", mode.data(), ok, count, elapsed);
	}

	void Scope(int n, bool assist)
	{
		// Parent process enforces the timeout: Join() has no external release.
		std::latch entered(n), done(n);
		CpuThreadPool pool(n);
		Probe::Quiesce(pool);
		for (int i = 0; i < n; ++i)
			pool.Submit([&] {
				entered.arrive_and_wait();
				TaskScope scope(pool);
				scope.Submit([] { });
				// Only for this fixture: one known, independent child per parent.
				if (assist)
					Probe::RunOne(pool, true);
				scope.Join();
				done.count_down();
			});
		entered.wait();
		std::puts("all parents started");
		std::fflush(stdout);
		done.wait();
	}

	// A single reserve thread can itself be occupied by another blocking call.
	// Require a grandchild from the same CPU pool to release that call.
	void NestedReserve(int n)
	{
		Pipe nested;
		std::vector<Pipe> waits(n);
		std::latch entered(n), queued(n), grandchild_queued(1);
		std::binary_semaphore resumed(0);
		std::atomic<int> parents{ }, children{ };
		CpuThreadPool pool(n);
		Probe::Quiesce(pool);
		for (int i = 0; i < n; ++i)
		{
			pool.Submit([&, i] {
				entered.arrive_and_wait();
				pool.Submit([&, i] {
					if (children.fetch_add(1) == 0)
					{
						pool.Submit([&] { nested.Release(); });
						grandchild_queued.count_down();
						nested.Wait();
					}
					waits[i].Release();
				});
				queued.count_down();
				waits[i].Wait();
				if (++parents == n)
					resumed.release();
			});
		}
		queued.wait();
		std::jthread reserve([&] {
			while (Probe::RunOne(pool, false))
			{
			}
		});
		grandchild_queued.wait();
		bool ok = resumed.try_acquire_for(30ms);
		std::printf("nested,%d,%d\n", ok, parents.load());
		if (!ok)
		{
			nested.Release();
			resumed.acquire();
		}
	}

	void LateIdle()
	{
		std::binary_semaphore held(0), free_peer(0), queued(0), done(0);
		Pipe owner;
		CpuThreadPool pool(2);
		Probe::Quiesce(pool);
		pool.Submit([&] {
			held.release();
			free_peer.acquire();
		});
		held.acquire();
		pool.Submit([&] {
			pool.Submit([&] { done.release(); });
			pool.NotifyBeforeBlocking();
			queued.release();
			owner.Wait();
		});
		queued.acquire();
		const auto start = Clock::now();
		free_peer.release();
		bool ok = done.try_acquire_for(30ms);
		std::printf("late,%d,%d,%.3f\n", ok, ok, Micros(start));
		owner.Release();
		if (!ok)
			done.acquire();
	}

	void Latency(int n, int samples)
	{
		// Alternate a hinted Join and an opaque system call. The driver enforces a timeout.
		struct Sample
		{
			Pipe pipe;
			std::binary_semaphore done{ 0 };
			double external{ };
			std::atomic<double> child{ };
		};
		std::vector<Sample> values(samples);
		CpuThreadPool pool(n);
		for (int i = 0; i < samples; ++i)
		{
			auto& s = values[i];
			Probe::Quiesce(pool);
			std::this_thread::sleep_for(std::chrono::microseconds(4500 + i * 367 % 4000));
			const auto submitted = Clock::now();
			pool.Submit([&, i, submitted] {
				s.external = Micros(submitted);
				const auto start = Clock::now();
				if (i % 2)
				{
					TaskScope scope(pool);
					scope.Submit([] { });
					scope.Join();
					s.child = Micros(start);
				}
				else
				{
					pool.Submit([&, start] {
						s.child = Micros(start);
						s.pipe.Release();
					});
					s.pipe.Wait();
				}
				s.done.release();
			});
			if (!s.done.try_acquire_for(100ms))
			{
				std::fprintf(stderr, "no progress in latency sample %d\n", i);
				std::exit(3);
			}
			std::printf("%s,%.3f,%.3f\n", i % 2 ? "join" : "opaque", s.external, s.child.load());
		}
	}

	void Cpu(int n)
	{
		std::binary_semaphore busy(0), release(0);
		CpuThreadPool pool(n);
		for (auto mode : { "idle", "one_busy" })
		{
			Probe::Quiesce(pool);
			if (std::string_view(mode) == "one_busy")
			{
				pool.Submit([&] {
					busy.release();
					release.acquire();
				});
				busy.acquire();
			}
			std::this_thread::sleep_for(15ms);
			const auto start = Clock::now();
			const auto cpu = std::clock();
			std::this_thread::sleep_for(350ms);
			std::printf("%s,%.4f\n", mode, 1e8 * (std::clock() - cpu) / CLOCKS_PER_SEC / Micros(start));
		}
		release.release();
	}

	void Chain(int n)
	{
		constexpr int length = 200000;
		std::binary_semaphore done(0);
		CpuThreadPool pool(n);
		auto next = [&](this auto self, int left) -> void {
			if (!left)
				return done.release();
			pool.Submit([self, left] { self(left - 1); });
		};
		Probe::Quiesce(pool);
		const auto start = Clock::now();
		pool.Submit([&] { next(length); });
		done.acquire();
		std::printf("chain,%.4f\n", Micros(start) * 1000 / length);
	}
}

int main(int argc, char** argv)
{
	if (argc < 3)
		return 2;
	const std::string_view mode = argv[1];
	const int n = std::atoi(argv[2]);
	const int rounds = argc > 3 ? std::atoi(argv[3]) : 1;
	if (n < 2 || rounds < 1)
		return 2;
	if (mode == "latency")
		Latency(n, rounds);
	else if (mode == "chain")
		Chain(n);
	else if (mode == "cpu")
		Cpu(n);
	else if (mode == "scope" || mode == "scope_help")
		Scope(n, mode == "scope_help");
	else if (mode == "nested")
	{
		for (int i = 0; i < rounds; ++i)
			NestedReserve(n);
	}
	else if (mode == "progress")
	{
		for (int i = 0; i < rounds; ++i)
		{
			if (n == 2)
				LateIdle();
			for (auto scenario : { "opaque", "hint", "resume", "help", "isolate", "reserve" })
				Saturated(n, scenario);
		}
	}
	else
		return 2;
}
