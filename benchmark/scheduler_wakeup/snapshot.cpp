#include "scheduler.h"
#include "snapshot_gates.h"
#include <cstdio>
#include <cstdlib>

using namespace std::chrono;
using namespace gate;

int main()
{
	for (std::string_view scenario : { "handoff", "post", "post_hint" })
	{
		handoff = scenario == "handoff";
		for (auto label : { "counter", "flags", "version" })
		{
			method = label;
			for (int i = 0; i < 60; ++i)
			{
				std::binary_semaphore done(0), release(0);
				double elapsed = 0;
				prism::CpuThreadPool pool(handoff ? 3 : 2);
				if (handoff)
					launch.acquire();
				else
					decided.acquire();
				pool.Submit([&] {
					if (handoff)
					{
						running.release();
						send.acquire();
					}
					const auto start = steady_clock::now();
					pool.Submit([&, start] {
						elapsed = duration<double, std::micro>(steady_clock::now() - start).count();
						done.release();
					});
					if (scenario == "post_hint")
						pool.NotifyBeforeBlocking();
					release.acquire();
				});
				if (handoff)
				{
					decided.acquire();
					send.release();
				}
				done.acquire();
				release.release();
				if (handoff)
					unblock_b.release();
				std::printf("%s,%s,%d,%.3f\n", scenario.data(), label, busy, elapsed);
				if (busy != (handoff && method != "flags"))
					std::abort();
			}
		}
	}
}
