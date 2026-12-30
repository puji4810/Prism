// scheduler_invariant_test.cpp
//
// Targeted regression tests that freeze correctness invariants most at risk
// during scheduler surgery: local routing, best-effort affinity, wakeup
// correctness, and zero-wakeup edge cases.

#include "scheduler.h"

#include <array>
#include <atomic>
#include <chrono>
#include <gtest/gtest.h>
#include <memory>
#include <mutex>
#include <semaphore>
#include <thread>
#include <vector>

using namespace prism;
using namespace std::chrono_literals;

TEST(ReadyQueueTest, ReusedChildSlotMovesJobOnceAndResetsStealState)
{
	struct Task
	{
		int& moves;
		explicit Task(int& count)
		    : moves(count)
		{
		}
		Task(Task&& other) noexcept
		    : moves(other.moves)
		{
			++moves;
		}
		void operator()() { }
	};

	detail::ChildGroup group;
	detail::ReadyQueue source, target;
	for (int round = 0; round < 2; ++round)
	{
		int moves = 0;
		InlineJob job{ Task{ moves } };
		moves = 0;
		source.emplace_back(detail::ScopedJob{ .group = group, .job = std::move(job) });
		EXPECT_EQ(moves, 1);
		target.TakeBack(source);
		ASSERT_TRUE(source.empty());
		ASSERT_EQ(target.size(), 1u);
#ifdef PRISM_RUNTIME_METRICS
		EXPECT_FALSE(target.front().stolen);
		target.front().stolen = true;
#endif
		auto work = std::move(target.front().job);
		target.pop_front();
		EXPECT_TRUE(target.empty());
		EXPECT_EQ(group.first, nullptr);
		EXPECT_EQ(group.last, nullptr);
	}
}

TEST(WorkerShardTest, CompetingWakeupsClaimOneRegistration)
{
	detail::WorkerShard<int> shard;
	std::atomic<std::size_t> idle{ 0 };
	{
		std::lock_guard lock(shard.mutex_);
		shard.RegisterWaitLocked(idle);
	}

	std::atomic<int> claims{ 0 };
	auto wake = [&] {
		if (shard.TryWake(idle) != 0)
			++claims;
	};
	std::jthread other(wake);
	wake();
	other.join();

	EXPECT_EQ(claims.load(), 1);
	EXPECT_EQ(idle.load(), 0);
	EXPECT_FALSE(shard.IsWaitingHint());
	EXPECT_TRUE(shard.semaphore_.try_acquire_for(1s));
	EXPECT_FALSE(shard.semaphore_.try_acquire());
}

TEST(WorkerShardTest, EmplaceReportsIdleCountOnlyWhenClaimingAWakeup)
{
	detail::WorkerShard<int> shard;
	std::atomic<std::size_t> idle{ 1 }; // Another worker remains idle.
	for (int round = 0; round < 2; ++round)
	{
		{
			std::lock_guard lock(shard.mutex_);
			shard.RegisterWaitLocked(idle);
		}
		const auto first = shard.Emplace(1, idle);
		EXPECT_EQ(first.depth, 1u);
		EXPECT_EQ(first.prev_idle, 2u);
		EXPECT_EQ(idle.load(), 1u);
		const auto second = shard.Emplace(2, idle);
		EXPECT_EQ(second.depth, 2u);
		EXPECT_EQ(second.prev_idle, 0u);
		EXPECT_EQ(shard.TryWake(idle), 0u);
		EXPECT_EQ(idle.load(), 1u);
		ASSERT_TRUE(shard.semaphore_.try_acquire_for(1s));
		EXPECT_FALSE(shard.semaphore_.try_acquire());
		int value;
		ASSERT_TRUE(shard.TryPop(value));
		ASSERT_TRUE(shard.TryPop(value));
	}
}

TEST(WorkerShardTest, ShareWakesOnePeerAndRechecksSourceDepth)
{
	using Shard = detail::WorkerShard<int>;
	std::array<Shard, 3> shards;
	auto& source = shards[0];
	std::atomic<std::size_t> idle{ 0 };
	for (auto* peer : { &shards[1], &shards[2] })
	{
		std::lock_guard lock(peer->mutex_);
		peer->RegisterWaitLocked(idle);
	}
	for (int i = 0; i < 4; ++i)
		EXPECT_EQ(source.Emplace(i, idle).prev_idle, 0u);

	auto share = [&] {
		return source.ShareWork(
		    0, shards.size(), 4, [&](std::size_t i) -> Shard& { return shards[i]; },
		    [&](Shard& peer) { peer.TakeBatchFrom(source, 2, [](int&) { }); }, idle);
	};
	EXPECT_EQ(share(), 2u);
	EXPECT_EQ(idle.load(), 1u);
	ASSERT_TRUE(shards[1].semaphore_.try_acquire_for(1s));
	EXPECT_EQ(source.Load(), 2u);
	EXPECT_EQ(shards[1].Load(), 2u);
	int value;
	ASSERT_TRUE(shards[1].TryPop(value));
	EXPECT_EQ(value, 2);
	ASSERT_TRUE(shards[1].TryPop(value));
	EXPECT_EQ(value, 3);

	EXPECT_EQ(share(), 0u);
	EXPECT_EQ(idle.load(), 1u);
	EXPECT_EQ(source.Load(), 2u);
	EXPECT_EQ(shards[2].Load(), 0u);
	EXPECT_TRUE(shards[2].IsWaitingHint());
	EXPECT_FALSE(shards[2].semaphore_.try_acquire());
}

// ---------------------------------------------------------------------------
// Helper: poll until predicate or timeout
// ---------------------------------------------------------------------------
template <typename Pred>
static bool PollUntil(Pred pred, std::chrono::milliseconds timeout = 5000ms)
{
	auto start = std::chrono::steady_clock::now();
	while (std::chrono::steady_clock::now() - start < timeout)
	{
		if (pred())
			return true;
		std::this_thread::yield();
	}
	return pred();
}

// ---------------------------------------------------------------------------
// INVARIANT 1: SelfSubmitRunsOnOwnWorker
//
// With every peer latched inside a blocking job, the owner is the only worker
// that can run its self-submitted child, so local routing is deterministic.
// Stealing is pull-only: a peer blocked in a job can never take the child,
// while a free peer legitimately may under the best-effort contract.
// ---------------------------------------------------------------------------
TEST(SchedulerInvariantTest, SelfSubmitRunsOnOwnWorker)
{
	CpuThreadPool scheduler(4);

	// Occupy all but one worker; the free worker then owns the outer job and
	// its child whether it receives the outer directly or steals it.
	constexpr int kLatchJobs = 3;
	std::counting_semaphore<kLatchJobs> peers_held(0), release_peers(0);
	for (int i = 0; i < kLatchJobs; ++i)
	{
		scheduler.Submit([&] {
			peers_held.release();
			release_peers.acquire();
		});
	}
	bool held = true;
	for (int i = 0; i < kLatchJobs; ++i)
	{
		held = peers_held.try_acquire_for(5s) && held;
	}

	std::atomic<bool> done{ false };
	std::thread::id outer_tid;
	std::thread::id inner_tid;

	scheduler.Submit([&scheduler, &done, &outer_tid, &inner_tid]() {
		outer_tid = std::this_thread::get_id();
		// Self-submit: worker submits a job from within its own execution.
		scheduler.Submit([&done, &inner_tid]() {
			inner_tid = std::this_thread::get_id();
			done.store(true, std::memory_order_release);
		});
	});

	const bool finished = PollUntil([&] { return done.load(std::memory_order_acquire); });
	release_peers.release(kLatchJobs); // Always free the latched peers before asserting.

	ASSERT_TRUE(held) << "latch jobs did not occupy the peer workers";
	ASSERT_TRUE(finished) << "Timed out waiting for self-submitted job";

	// The inner job must run on the same worker as the outer job.
	EXPECT_EQ(outer_tid, inner_tid) << "Self-submit from worker must run on same worker thread (no dispatcher mediation)";
}

// ---------------------------------------------------------------------------
// INVARIANT 2: SubmitInPinnedTaskStaysOnWorker
//
// With every peer latched inside a blocking job, a small SubmitIn burst stays
// on the captured worker: peers blocked in jobs cannot steal, while free
// peers legitimately could under the best-effort affinity contract.
// ---------------------------------------------------------------------------
TEST(SchedulerInvariantTest, SubmitInPinnedTaskStaysOnWorker)
{
	CpuThreadPool scheduler(4);

	constexpr int kLatchJobs = 3;
	std::counting_semaphore<kLatchJobs> peers_held(0), release_peers(0);
	for (int i = 0; i < kLatchJobs; ++i)
	{
		scheduler.Submit([&] {
			peers_held.release();
			release_peers.acquire();
		});
	}
	bool held = true;
	for (int i = 0; i < kLatchJobs; ++i)
	{
		held = peers_held.try_acquire_for(5s) && held;
	}

	std::atomic<int> done_count{ 0 };
	std::thread::id outer_tid;
	std::vector<std::thread::id> inner_tids;
	std::mutex tids_mutex;
	constexpr int kAffinityJobs = 10;

	scheduler.Submit([&scheduler, &done_count, &outer_tid, &inner_tids, &tids_mutex]() {
		outer_tid = std::this_thread::get_id();
		auto ctx = scheduler.CaptureContext();
		ASSERT_TRUE(ctx.IsValid());

		// Submit a small burst through the captured context.
		for (int i = 0; i < kAffinityJobs; ++i)
		{
			scheduler.SubmitIn(ctx, [&done_count, &inner_tids, &tids_mutex]() {
				{
					std::lock_guard lock(tids_mutex);
					inner_tids.push_back(std::this_thread::get_id());
				}
				done_count.fetch_add(1, std::memory_order_release);
			});
		}
	});

	const bool finished = PollUntil([&] { return done_count.load(std::memory_order_acquire) == kAffinityJobs; });
	release_peers.release(kLatchJobs); // Always free the latched peers before asserting.

	ASSERT_TRUE(held) << "latch jobs did not occupy the peer workers";
	ASSERT_TRUE(finished) << "Timed out waiting for affinity jobs";

	// Every single affinity job must have run on the same worker.
	std::lock_guard lock(tids_mutex);
	ASSERT_EQ(inner_tids.size(), static_cast<std::size_t>(kAffinityJobs));
	for (std::size_t i = 0; i < inner_tids.size(); ++i)
	{
		EXPECT_EQ(inner_tids[i], outer_tid) << "Affinity job " << i << " ran on wrong worker — pinning invariant violated";
	}
}

// ---------------------------------------------------------------------------
// INVARIANT 3: NoLostWakeupsAcrossFallbackPaths
//
// Under high-volume mixed submission (Submit + SubmitIn), every job must
// complete exactly once. No wakeups may be lost across the fallback/dispatch
// paths. This stress-tests semaphore/futex correctness.
// ---------------------------------------------------------------------------
TEST(SchedulerInvariantTest, NoLostWakeupsAcrossFallbackPaths)
{
	CpuThreadPool scheduler(4);

	auto submit_counter = std::make_shared<std::atomic<int>>(0);
	auto affinity_counter = std::make_shared<std::atomic<int>>(0);
	constexpr int kNumTasks = 500;

	// Submit a mix of dispatched and affinity jobs.
	for (int i = 0; i < kNumTasks; ++i)
	{
		scheduler.Submit([submit_counter]() { submit_counter->fetch_add(1, std::memory_order_relaxed); });

		scheduler.Submit([&scheduler, affinity_counter]() {
			auto ctx = scheduler.CaptureContext();
			if (ctx.IsValid())
			{
				scheduler.SubmitIn(ctx, [affinity_counter]() { affinity_counter->fetch_add(1, std::memory_order_relaxed); });
			}
			else
			{
				// Fallback: context invalid (shouldn't happen from worker)
				affinity_counter->fetch_add(1, std::memory_order_relaxed);
			}
		});
	}

	ASSERT_TRUE(PollUntil(
	    [&] {
		    return submit_counter->load(std::memory_order_acquire) == kNumTasks
		        && affinity_counter->load(std::memory_order_acquire) == kNumTasks;
	    },
	    10s))
	    << "Lost wakeups: submit=" << submit_counter->load() << " affinity=" << affinity_counter->load() << " expected=" << kNumTasks;

	EXPECT_EQ(submit_counter->load(), kNumTasks);
	EXPECT_EQ(affinity_counter->load(), kNumTasks);
}

// ---------------------------------------------------------------------------
// INVARIANT 4: ZeroWakeupEmptySchedulerMainSubmit
//
// Submitting a single job from the main thread to an otherwise idle scheduler
// must complete without any prior wakeup activity. This is the zero-wakeup
// cold-start edge case.
// ---------------------------------------------------------------------------
TEST(SchedulerInvariantTest, ZeroWakeupEmptySchedulerMainSubmit)
{
	CpuThreadPool scheduler(4);

	std::atomic<bool> done{ false };

	// Single job, no other work in the system.
	scheduler.Submit([&done]() { done.store(true, std::memory_order_release); });

	ASSERT_TRUE(PollUntil([&] { return done.load(std::memory_order_acquire); }))
	    << "Single main-thread submit to idle scheduler never completed";

	EXPECT_TRUE(done.load());
}

TEST(SchedulerInvariantTest, SubmitOverloadsDrainAcrossIdleTransitions)
{
	// Cover both Submit overloads without a later submit to rescue a stranded tail.
	constexpr std::array kSizes{ 1, 2, 17, 64, 128, 257 };
	constexpr int kRounds = 24;
	std::vector<std::atomic<int>> visits(kRounds * kSizes.back());
	int submitted = 0;
	std::atomic<int> completed{ 0 };
	{
		CpuThreadPool scheduler(2);
		for (int round = 0; round < kRounds; ++round)
		{
			if (round % 3 == 0)
				std::this_thread::sleep_for(1ms);
			const int count = kSizes[round % kSizes.size()];
			for (int i = 0; i < count; ++i)
			{
				auto job = [&, id = submitted++] {
					++visits[id];
					++completed;
				};
				if (i % 2 == 0)
					scheduler.Submit(std::move(job));
				else
					scheduler.Submit(CpuThreadPool::Job(std::move(job)));
			}
			ASSERT_TRUE(PollUntil([&] { return completed.load() == submitted; })) << "round " << round;
		}
	}
	for (int i = 0; i < submitted; ++i)
		EXPECT_EQ(visits[i].load(), 1) << "job " << i;
}

TEST(SchedulerInvariantTest, QueuedJobsWaitForWorkerCapacity)
{
	std::counting_semaphore<2> started(0), release(0);
	std::binary_semaphore first_job(0);
	std::atomic<int> completed{ 0 };
	CpuThreadPool scheduler(2);
	for (int i = 0; i < 2; ++i)
		scheduler.Submit([&] {
			started.release();
			release.acquire();
		});

	if (!started.try_acquire_for(2s) || !started.try_acquire_for(2s))
	{
		release.release(2);
		FAIL() << "Both workers must be occupied before queueing work";
	}

	// The patrol thread must leave user jobs to workers.
	// One returning worker must then drain the burst, including its peer's queue.
	constexpr int kJobs = 65;
	for (int i = 0; i < kJobs; ++i)
		scheduler.Submit([&] {
			if (++completed == 1)
				first_job.release();
		});
	EXPECT_FALSE(first_job.try_acquire_for(10ms));
	release.release();
	const bool drained = PollUntil([&] { return completed.load() == kJobs; }, 2s);
	release.release();
	EXPECT_TRUE(drained);
}

TEST(SchedulerInvariantTest, PeerRescuesSingleChildAcrossIdleTransitions)
{
	std::binary_semaphore child_done(0), release_owner(0), owner_done(0);
	CpuThreadPool scheduler(2);
	for (int round = 0; round < 20; ++round)
	{
		// Let both workers park. A single child stays below the share
		// threshold and its owner blocks without giving the peer a hint.
		std::this_thread::sleep_for(1ms);
		scheduler.Submit([&] {
			scheduler.Submit([&] { child_done.release(); });
			release_owner.acquire();
			owner_done.release();
		});
		const bool rescued = child_done.try_acquire_for(2s);
		release_owner.release();
		ASSERT_TRUE(rescued) << "round " << round;
		ASSERT_TRUE(owner_done.try_acquire_for(2s));
	}
}

TEST(SchedulerInvariantTest, BurstThenIdleThenSingleSubmitKeepsWaking)
{
	std::atomic<int> completed{ 0 };
	CpuThreadPool scheduler(4);
	int expected = 0;
	for (int round = 0; round < 40; ++round)
	{
		for (int i = 0; i < 256; ++i)
			scheduler.Submit([&] { completed.fetch_add(1, std::memory_order_release); });
		expected += 256;
		ASSERT_TRUE(PollUntil([&] { return completed.load(std::memory_order_acquire) == expected; }));
		// Exercise both active-to-idle races and already sleeping workers.
		if (round % 2 == 0)
			std::this_thread::sleep_for(1ms);
		scheduler.Submit([&] { completed.fetch_add(1, std::memory_order_release); });
		++expected;
		ASSERT_TRUE(PollUntil([&] { return completed.load(std::memory_order_acquire) == expected; }));
	}
}

TEST(SchedulerInvariantTest, ConcurrentSubmissionsAndChildrenExecuteEachJobOnce)
{
	constexpr int kProducers = 4;
	constexpr int kPerProducer = 1000;
	std::vector<std::atomic<int>> visits(kProducers * kPerProducer * 2);
	std::atomic<int> completed{ 0 };
	{
		CpuThreadPool scheduler(4);
		std::vector<std::jthread> producers;
		for (int p = 0; p < kProducers; ++p)
		{
			producers.emplace_back([&, p] {
				for (int i = 0; i < kPerProducer; ++i)
				{
					const int id = (p * kPerProducer + i) * 2;
					scheduler.Submit([&, id] {
						visits[id].fetch_add(1, std::memory_order_relaxed);
						scheduler.SubmitIn(scheduler.CaptureContext(), [&, id] {
							visits[id + 1].fetch_add(1, std::memory_order_relaxed);
							completed.fetch_add(1, std::memory_order_release);
						});
						completed.fetch_add(1, std::memory_order_release);
					});
				}
			});
		}
		for (auto& producer : producers)
			producer.join();
		EXPECT_TRUE(PollUntil([&] { return completed.load(std::memory_order_acquire) == static_cast<int>(visits.size()); }));
	}
	for (std::size_t id = 0; id < visits.size(); ++id)
		EXPECT_EQ(visits[id].load(), 1) << "job " << id;
}

TEST(SchedulerInvariantTest, PeerDrainsBusyOwnersBacklogIncludingSubmitIn)
{
	constexpr int kJobs = 4096;
	std::vector<std::atomic<int>> visits(kJobs);
	std::atomic<int> completed{ 0 };
	std::binary_semaphore queued(0), release_owner(0);
	{
		CpuThreadPool scheduler(2);
		scheduler.Submit([&] {
			const auto ctx = scheduler.CaptureContext();
			for (int i = 0; i < kJobs; ++i)
			{
				auto job = [&, id = std::make_unique<int>(i)] {
					visits[*id].fetch_add(1, std::memory_order_relaxed);
					completed.fetch_add(1, std::memory_order_release);
				};
				if (i % 2 == 0)
					scheduler.Submit(std::move(job));
				else
					scheduler.SubmitIn(ctx, std::move(job));
			}
			queued.release();
			release_owner.acquire();
		});
		const bool owner_queued = queued.try_acquire_for(5s);
		if (owner_queued)
		{
			// The next external submission goes to the other worker. The owner
			// cannot execute any child before the assertion below, so all must be stolen.
			scheduler.Submit([] { });
			EXPECT_TRUE(PollUntil([&] { return completed.load(std::memory_order_acquire) == kJobs; }));
		}
		// Release before asserting setup success so failures cannot strand the owner.
		release_owner.release();
		EXPECT_TRUE(owner_queued);
	}
	for (int id = 0; id < kJobs; ++id)
		EXPECT_EQ(visits[id].load(), 1) << "job " << id;
}

TEST(SchedulerInvariantTest, LocalFanoutWakesSleepingPeersWithoutExternalSubmit)
{
	constexpr int kJobs = 1024;
	std::vector<std::atomic<int>> visits(kJobs);
	std::atomic<int> completed{ 0 };
	std::binary_semaphore queued(0), release_owner(0);
	{
		CpuThreadPool scheduler(4);
		scheduler.Submit([&] {
			const auto ctx = scheduler.CaptureContext();
			for (int i = 0; i < kJobs; ++i)
			{
				auto child = [&, i] {
					visits[i].fetch_add(1, std::memory_order_relaxed);
					completed.fetch_add(1, std::memory_order_release);
				};
				if (i % 2 == 0)
					scheduler.Submit(std::move(child));
				else
					scheduler.SubmitIn(ctx, std::move(child));
			}
			queued.release();
			release_owner.acquire();
		});
		const bool owner_queued = queued.try_acquire_for(2s);
		const bool peers_drained = owner_queued && PollUntil([&] { return completed.load(std::memory_order_acquire) == kJobs; }, 2s);
		// Unblock the owner even on failure, so a broken wake protocol fails rather than hangs.
		release_owner.release();
		EXPECT_TRUE(owner_queued);
		EXPECT_TRUE(peers_drained) << "Local children remained queued while peers slept";
	}
	for (int i = 0; i < kJobs; ++i)
		EXPECT_EQ(visits[i].load(), 1) << "job " << i;
}

TEST(SchedulerInvariantTest, LocalFanoutActivatesEveryIdlePeer)
{
	constexpr int kJobs = 256;
	std::binary_semaphore release_owner(0);
	std::counting_semaphore<kJobs> started(0), release_children(0);
	CpuThreadPool scheduler(4);
	scheduler.Submit([&] {
		for (int i = 0; i < kJobs; ++i)
			scheduler.Submit([&] {
				started.release();
				release_children.acquire();
			});
		release_owner.acquire();
	});
	// Each child blocks its worker, so three starts require all three peers.
	int active_peers = 0;
	while (active_peers < 3 && started.try_acquire_for(2s))
		++active_peers;
	release_children.release(kJobs);
	release_owner.release();
	EXPECT_EQ(active_peers, 3);
}

TEST(SchedulerInvariantTest, LocalBurstsRaceWithPeerSleepWithoutLosingWork)
{
	constexpr int kJobs = 256;
	std::atomic<int> completed{ 0 };
	std::binary_semaphore release_owner(0), owner_done(0);
	CpuThreadPool scheduler(4);
	for (int round = 0; round < 40; ++round)
	{
		if (round % 2 == 0)
			std::this_thread::sleep_for(1ms);
		scheduler.Submit([&] {
			for (int i = 0; i < kJobs; ++i)
				scheduler.Submit([&] { completed.fetch_add(1, std::memory_order_release); });
			release_owner.acquire();
			owner_done.release();
		});
		const bool drained = PollUntil([&] { return completed.load(std::memory_order_acquire) == (round + 1) * kJobs; }, 2s);
		release_owner.release();
		const bool owner_returned = owner_done.try_acquire_for(2s);
		ASSERT_TRUE(drained) << "burst " << round;
		ASSERT_TRUE(owner_returned);
	}
}

// ---------------------------------------------------------------------------
// Regression: a worker that was never notified must still reach the idle
// rescan loop. The single child stays below the share threshold, so only a
// peer rescan can move it off the blocked owner's queue — previously a
// never-woken peer blocked on its initial acquire forever.
// ---------------------------------------------------------------------------
TEST(SchedulerInvariantTest, NeverWokenPeerRescuesChildOfBlockedOwner)
{
	CpuThreadPool scheduler(4);

	std::binary_semaphore owner_blocked(0), release_owner(0), child_done(0);
	std::thread::id owner_tid;
	std::thread::id child_tid;

	scheduler.Submit([&] {
		owner_tid = std::this_thread::get_id();
		scheduler.Submit([&] {
			child_tid = std::this_thread::get_id();
			child_done.release();
		});
		owner_blocked.release();
		release_owner.acquire();
	});

	ASSERT_TRUE(owner_blocked.try_acquire_for(5s));
	// The owner cannot pop its own queue while blocked inside the job.
	const bool rescued = child_done.try_acquire_for(2s);
	release_owner.release(); // Unblock the owner even on failure, so a broken rescan fails rather than hangs.

	EXPECT_TRUE(rescued) << "child stayed queued behind the blocked owner — a never-woken peer never reached the rescan loop";
	if (rescued)
	{
		EXPECT_NE(child_tid, owner_tid) << "child ran on the blocked owner instead of migrating";
	}
}
