#include "scheduler.h"
#include "trace.h"
#include <cmath>
#include <cstdio>
#include <cstdlib>
#include <latch>
#include <string_view>

using namespace std::chrono_literals;
using namespace prism;
using trace::Clock;

namespace prism
{
	struct Probe
	{
		static void Quiesce(CpuThreadPool& pool)
		{
			while (pool.idle_workers_.load() != pool.WorkerCount())
				std::this_thread::sleep_for(10us);
		}
		static std::size_t Worker() { return CpuThreadPool::current_worker_index_; }
		static auto HoldQueue(CpuThreadPool& pool) { return std::unique_lock(pool.priority_mutex_); }
		// Control for vector reallocation under the heap lock. Only used on
		// a newly constructed, quiescent pool, before the first priority push.
		static void Reserve(CpuThreadPool& pool, int count)
		{
			using Task = CpuThreadPool::PriorityTask;
			std::vector<Task> storage;
			storage.reserve(count);
			auto lock = HoldQueue(pool);
			if (!pool.priority_queue_.empty())
				std::abort();
			pool.priority_queue_ = decltype(pool.priority_queue_)(std::less<Task>(), std::move(storage));
		}
	};
}

namespace
{
	using Time = Clock::time_point;
	double Us(Time start, Time end = Clock::now()) { return std::chrono::duration<double, std::micro>(end - start).count(); }
	double Quantile(std::vector<double> values, double q)
	{
		if (values.empty())
			std::abort();
		std::sort(values.begin(), values.end());
		return values[static_cast<size_t>(std::ceil(values.size() * q)) - 1];
	}

	void Transitions()
	{
		using namespace trace;
		{
			CpuThreadPool pool(12);
			Probe::Quiesce(pool);
			std::this_thread::sleep_for(20ms);
			const int a = ticks, b = parks, c = wakes;
			std::this_thread::sleep_for(500ms);
			std::printf("idle,1,%d,%d,%d,0\n", ticks - a, parks - b, wakes - c);
		}
		if (!on_demand)
			return;

		// Hold the dispatcher after its last all-idle check, before acquire.
		// The first work notification must survive this exact window.
		constexpr int repeats = 200;
		for (std::string_view route : { "submit", "priority", "timer", "continuation" })
		{
			const int a = ticks, b = parks, c = wakes;
			int misses = 0;
			for (int i = 0; i < repeats; ++i)
			{
				std::binary_semaphore entered(0), release(0), child(0);
				hold_park = true;
				CpuThreadPool pool(2);
				held.acquire();
				const int before = ticks;
				auto parent = [&] {
					pool.Submit([&] { child.release(); });
					entered.release();
					release.acquire();
				};
				if (route == "priority")
					pool.SubmitWithPriority(parent, 3);
				else if (route == "timer")
					pool.SubmitAfter(1ms, parent);
				else if (route == "continuation")
					pool.SubmitContinuation({ }, parent);
				else
					pool.Submit(parent);
				if (route != "priority")
					entered.acquire();
				resume.release();
				if (route == "priority")
					entered.acquire();
				const auto end = Clock::now() + 25ms;
				while (ticks == before && Clock::now() < end)
					std::this_thread::sleep_for(20us);
				const bool active = ticks != before;
				const bool rescued = child.try_acquire_until(end);
				if (!active || !rescued)
					++misses;
				release.release();
			}
			std::printf("%s,%d,%d,%d,%d,%d\n", route.data(), repeats, ticks - a, parks - b, wakes - c, misses);
		}
	}

	// Isolate the effect of waiting for priority_mutex_. No task body holds the lock.
	void LockDelay()
	{
		for (int round = 0; round < 20; ++round)
		{
			std::binary_semaphore entered(0), release(0), done(0), priority_done(0);
			CpuThreadPool::Context owner;
			Time ran;
			CpuThreadPool pool(2);
			Probe::Quiesce(pool);
			std::this_thread::sleep_for(8ms);
			pool.Submit([&] {
				owner = pool.CaptureContext();
				entered.release();
				release.acquire();
			});
			entered.acquire();
			std::this_thread::sleep_for(13ms);
			trace::hold_wake = true;
			pool.SubmitWithPriority([&] { priority_done.release(); }, 8);
			trace::held.acquire();
			auto lock = Probe::HoldQueue(pool);
			const int before = trace::ticks;
			const auto start = Clock::now();
			trace::resume.release();
			pool.SubmitIn(owner, [&] {
				ran = Clock::now();
				done.release();
			});
			std::this_thread::sleep_until(start + 6ms);
			const int checks = trace::ticks - before;
			const auto end = Clock::now();
			lock.unlock();
			done.acquire();
			release.release();
			priority_done.acquire();
			std::printf("%d,%d,%d,%.3f,%.3f\n", round + 1, checks, ran < end, Us(start, ran), Us(start, end));
		}
	}

	void Pressure(std::string_view scenario)
	{
		const bool large = scenario == "sustained" || scenario == "reserved";
		const int count = large ? 1048576 : 65536;
		const bool live = scenario == "live" || large;
		trace::isolated = scenario == "isolated";
		trace::target = count;
		trace::hold_wake = !live;
		trace::checks.reserve(4096);
		trace::attempts.reserve(4096);
		std::vector<std::atomic<int>> visits(count);
		std::vector<double> waits(count);
		std::atomic<int> completed{ };
		std::binary_semaphore held_owner(0), release_owner(0), finished(0);
		CpuThreadPool::Context ctx;
		Time start, finish;
		std::vector<double> probes;
		int during = 0, spare_wakes = 0;
		struct Sample
		{
			std::binary_semaphore done{ 0 };
			Time time;
		};
		std::deque<Sample> samples;
		{
			CpuThreadPool pool(12);
			Probe::Quiesce(pool);
			if (scenario == "reserved")
				Probe::Reserve(pool, count);
			std::this_thread::sleep_for(7ms);
			pool.Submit([&] {
				if (trace::isolated && Probe::Worker() != 0)
					std::abort();
				ctx = pool.CaptureContext();
				held_owner.release();
				release_owner.acquire();
			});
			held_owner.acquire();
			auto push = [&](int id) {
				const auto posted = Clock::now();
				pool.SubmitWithPriority(
				    [&, id, posted] {
					    const auto now = Clock::now();
					    if (visits[id].fetch_add(1) != 0)
						    std::abort();
					    waits[id] = Us(live ? posted : start, now);
					    if (++completed == count)
					    {
						    finish = Clock::now();
						    finished.release();
					    }
				    },
				    id % 16 == 0 ? 8 : 1);
			};
			std::vector<std::jthread> producers;
			std::latch go(1);
			if (live)
			{
				for (int j = 0; j < 4; ++j)
					producers.emplace_back([&, j] {
						go.wait();
						for (int i = j; i < count; i += 4)
							push(i);
					});
				go.count_down();
			}
			else
			{
				push(0);
				trace::held.acquire();
				for (int i = 1; i < count; ++i)
					push(i);
				start = Clock::now();
				trace::resume.release();
			}
			while (!trace::running)
				std::this_thread::sleep_for(10us);

			// Only one probe at a time, on the blocked owner's own queue.
			// All probe state lives through pool teardown.
			while (!trace::drained)
			{
				auto& s = samples.emplace_back();
				const auto posted = Clock::now();
				pool.SubmitIn(ctx, [&s] {
					s.time = Clock::now();
					s.done.release();
				});
				s.done.acquire();
				probes.push_back(Us(posted, s.time));
				std::this_thread::sleep_for(100us);
			}
			for (auto& s : samples)
				during += s.time < trace::last;
			producers.clear();
			finished.acquire();
			std::this_thread::sleep_for(15ms);
			spare_wakes = trace::wakes.load() - trace::last_wakes;
			release_owner.release();
		}

		std::vector<double> high, low;
		for (int i = 0; i < count; ++i)
		{
			if (visits[i] != 1)
				std::abort();
			(i % 16 == 0 ? high : low).push_back(waits[i]);
		}
		const auto in_window = [](Time t) { return trace::first <= t && t <= trace::last; };
		int checks = 0;
		auto boundary = trace::first;
		double max_gap = 0;
		for (auto t : trace::checks)
		{
			if (in_window(t))
			{
				++checks;
				max_gap = std::max(max_gap, Us(boundary, t));
				boundary = t;
			}
		}
		max_gap = std::max(max_gap, Us(boundary, trace::last));
		const auto attempts = std::count_if(trace::attempts.begin(), trace::attempts.end(), in_window);
		std::printf("%d,%.3f,%d,%ld,%.3f,%zu,%d,%.3f,%.3f,%.3f,%.3f,%.3f,%d,%.3f,%d\n", trace::dispatched,
		    Us(trace::first, trace::last) / 1000, checks, static_cast<long>(attempts), max_gap, probes.size(), during, Quantile(probes, .5),
		    Quantile(probes, .99), Quantile(probes, 1), Quantile(high, .99), Quantile(low, .99), completed.load(), Us(trace::last, finish),
		    spare_wakes);
	}
}

int main(int argc, char** argv)
{
	if (argc != 2)
		return 2;
	const std::string_view scenario(argv[1]);
	if (scenario == "transitions")
		Transitions();
	else if (scenario == "lock")
		LockDelay();
	else if (scenario == "live" || scenario == "sustained" || scenario == "reserved" || scenario == "prefill" || scenario == "isolated")
		Pressure(scenario);
	else
		return 2;
}
