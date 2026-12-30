#pragma once
#include <array>
#include <atomic>
#include <semaphore>
#include <string_view>

// Gates affect only the first sleep of each thread in the instrumented binary.
// A = worker 0, B = worker 1 (handoff only), C = last worker / observer.
namespace gate
{
	inline std::string_view method;
	inline bool handoff, busy;
	inline std::binary_semaphore a_ready(0), b_ready(0), park_b(0), allow_b(0), unblock_b(0);
	inline std::binary_semaphore launch(0), running(0), decided(0), send(0);
	inline thread_local bool first = true, observing = false;

	inline void BeforeRegister(size_t i)
	{
		if (first && handoff && i == 1)
		{
			park_b.release();
			allow_b.acquire();
		}
	}

	inline void Registered(size_t i)
	{
		if (!first)
			return;
		first = false;
		if (!i)
			a_ready.release();
		else if (handoff && i == 1)
		{
			b_ready.release();
			unblock_b.acquire();
		}
		else
		{
			a_ready.acquire();
			if (handoff)
				park_b.acquire();
			observing = true;
		}
	}

	inline void AfterA()
	{
		if (!handoff)
			return;
		launch.release();
		running.acquire(); // A is executing the parent before B can register.
		allow_b.release();
		b_ready.acquire();
	}

	inline bool Decide(size_t, const auto& workers, const auto& count)
	{
		const auto active = [&] { return count.load(std::memory_order_relaxed) < workers.size(); };
		if (!observing)
			return active();
		observing = false;
		if (method == "counter")
		{
			AfterA();
			busy = active();
		}
		else
		{
			busy = false;
			std::array<std::uint64_t, 3> seen{ };
			for (size_t i = 0; i < workers.size(); ++i)
			{
				if (method == "flags")
					busy |= !workers[i].IsWaitingHint();
				else
				{
					seen[i] = workers[i].version_.load();
					busy |= !(seen[i] & 1);
				}
				if (i == 0)
					AfterA();
			}
			if (method == "version")
				for (size_t i = 0; i < workers.size(); ++i)
					busy |= workers[i].version_.load() != seen[i];
		}
		decided.release();
		return busy;
	}
}
