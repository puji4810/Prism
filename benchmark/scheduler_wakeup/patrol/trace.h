#pragma once
#include <atomic>
#include <chrono>
#include <semaphore>
#include <vector>

// Only the instrumented pressure/transition binary sees these hooks.
// One pool at a time. Dispatcher-only measurements are read after join.
namespace trace
{
	using Clock = std::chrono::steady_clock;
	inline bool isolated = false;
	inline bool Separate(std::size_t a, std::size_t b) { return isolated && ((a < 2) != (b < 2)); }

	inline std::atomic<bool> hold_park{ }, hold_wake{ };
	inline std::binary_semaphore held(0), resume(0);
	inline std::atomic<int> ticks{ }, parks{ }, wakes{ };
	inline std::vector<Clock::time_point> checks, attempts;
	inline int dispatched{ }, target{ }, last_wakes{ };
	inline Clock::time_point first, last;
	inline std::atomic<bool> running{ }, drained{ };

	inline void Pause(std::atomic<bool>& flag)
	{
		if (flag.exchange(false))
		{
			held.release();
			resume.acquire();
		}
	}

	inline void Tick()
	{
		checks.push_back(Clock::now());
		++ticks;
	}

	inline void Attempt() { attempts.push_back(Clock::now()); }

	inline void Park()
	{
		++parks;
		Pause(hold_park);
	}

	inline void Woken()
	{
		++wakes;
		Pause(hold_wake);
	}

	inline void Dispatched()
	{
		if (++dispatched == 1)
		{
			first = Clock::now();
			running = true;
		}
		if (dispatched == target)
		{
			last = Clock::now();
			last_wakes = wakes.load();
			drained = true;
		}
	}
}
