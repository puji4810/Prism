"""Run after building patrol-* in the Prism root. One process at a time."""
import csv
import random
import subprocess
import sys
from pathlib import Path

ROOT = Path("build/patrol")
MODES = ("hybrid", "watch", "park", "fair", "deep")
PRESSURE_HEADER = (
    "round", "policy", "scenario", "dispatched", "dispatch_ms", "checks", "wake_attempts",
    "max_gap_us", "probe_count", "during_dispatch", "p50_us", "p99_us", "max_us",
    "high_p99_us", "low_p99_us", "completed", "drain_us", "extra_wakes",
)


def run(mode, binary, *args):
    command = [ROOT / mode / binary, *map(str, args)]
    result = subprocess.run(command, capture_output=True, text=True, timeout=20)
    if result.returncode:
        raise RuntimeError((command, result.returncode, result.stderr))
    return result.stdout.splitlines()


def order(rounds, modes=MODES):
    rng = random.Random(13700)
    for i in range(rounds):
        for mode in rng.sample(modes, len(modes)):
            yield i + 1, mode


def cpu():
    yield "round", "policy", "workers", "scenario", "percent"
    for n in (2, 12, 64):
        for i, mode in order(5):
            for line in run(mode, "probe", "cpu", n):
                yield i, mode, n, *line.split(",")


def latency():
    yield "round", "policy", "workers", "scenario", "external_us", "child_us"
    for n in (2, 12):
        for i, mode in order(3):
            for line in run(mode, "probe", "latency", n, 120):
                yield i, mode, n, *line.split(",")


def throughput():
    yield "round", "policy", "scenario", "workers", "producers", "tasks_s"
    for case, count, tasks in (("priority", 1, 120000), ("priority", 4, 48000),
                               ("external", 1, 180000), ("external", 4, 96000),
                               ("local", 1, 180000), ("fanout", 1, 48000)):
        for i, mode in order(9):
            line, = run(mode, "bench", case, 12, count, tasks, 1, 2048)
            yield i, mode, case, 12, count, line.split("tasks_per_second=")[1]


def pressure(modes=MODES, workloads=("live", "prefill", "isolated"), rounds=9):
    yield PRESSURE_HEADER
    for case in workloads:
        for i, mode in order(rounds, modes):
            line, = run(mode, "trace", case)
            yield i, mode, case, *line.split(",")


def tuning():
    yield from pressure(("b8", "fair", "b128", "timed"))


def sustained():
    yield from pressure(("hybrid", "watch", "fair", "timed"), ("sustained",), 7)


def capacity():
    # Interleave equal-sized bursts with and without preallocated heap storage.
    yield PRESSURE_HEADER
    configs = [(m, c) for m in ("fair", "timed") for c in ("sustained", "reserved")]
    for i, (mode, case) in order(7, configs):
        line, = run(mode, "trace", case)
        yield i, mode, case, *line.split(",")


def standby():
    yield "round", "policy", "workers", "scenario", "percent"
    for i, mode in order(5, ("fair", "timed")):
        for line in run(mode, "probe", "cpu", 12):
            yield i, mode, 12, *line.split(",")


def blocked():
    yield "round", "policy", "workers", "scenario", "ok", "completed_children", "elapsed_us"
    for i, mode in order(5, ("fair", "timed")):
        for line in run(mode, "probe", "progress", 12):
            yield i, mode, 12, *line.split(",")


def priority():
    yield "round", "policy", "producers", "tasks_s"
    for producers, count in ((1, 120000), (4, 48000)):
        for i, mode in order(9, ("b8", "fair", "b128", "timed")):
            line, = run(mode, "bench", "priority", 12, producers, count, 1)
            yield i, mode, producers, line.split("tasks_per_second=")[1]


def lock():
    yield "policy", "round", "checks", "during_lock", "start_us", "lock_us"
    for mode in (*MODES, "timed"):
        for line in run(mode, "trace", "lock"):
            yield mode, *line.split(",")


def transitions():
    yield "policy", "scenario", "samples", "checks", "parks", "resumes", "misses"
    for mode in (*MODES, "timed"):
        for line in run(mode, "trace", "transitions"):
            yield mode, *line.split(",")


def database():
    yield "round", "policy", "scenario", "sample", "ops_s", "p50_us", "p99_us", "p999_us", "p9999_us", "first_p95_us", "elapsed_us"
    for case, ops in (("read", 100000), ("write", 10000)):
        for i, mode in order(7, ("hybrid", "watch", "fair", "deep")):
            for line in run(mode, "db", case, 4, ops, 2)[1:]:
                yield i, mode, case, *line.split(",")


if __name__ == "__main__":
    out = ROOT / "results"
    out.mkdir(exist_ok=True)
    cases = (cpu, latency, throughput, pressure, tuning, priority, lock, transitions, database,
             sustained, standby, blocked, capacity)
    selected = set(sys.argv[1:])
    if selected - {f.__name__ for f in cases}:
        sys.exit("unknown workload")
    for case in cases:
        if not selected or case.__name__ in selected:
            print(case.__name__, flush=True)
            with (out / (case.__name__ + ".csv")).open("w", buffering=1) as file:
                csv.writer(file, lineterminator="\n").writerows(case())
