# Scheduler wakeup experiments

For the current worker pool, run `bash benchmark/scheduler_wakeup/build.sh bench hybrid` from the Prism root. The unmodified scheduler and the Linux probes are built under `build/wake-n-next/hybrid/`. Use `probe latency 12 120` to sample child wakeups and `probe progress 2 10` to exercise blocked workers.

The comparison patches, the policy matrix and `patrol/pressure.cpp` belong to the [December 23 experiments](../../docs/benchmarks/scheduler-patrol-20261223/README.md). They require the matching pre-rollout snapshot, which included the old task priority queue and CPU timers. The current Xmake targets exclude these historical fixtures. See the [dedicated patrol measurements](../../docs/benchmarks/scheduler-dedicated-patrol-20261224/README.md) for the version immediately before CPU timers were removed.
