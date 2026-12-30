"""Run serially after build.sh. Output one CSV per workload under build/wake-n-next/results."""
import csv
import random
import subprocess
import sys
from pathlib import Path

ROOT = Path("build/wake-n-next")
WATCH = "--watch" in sys.argv
OUT = ROOT / "results" / ("watch" if WATCH else "")
OUT.mkdir(parents=True, exist_ok=True)
MODES = ("hybrid", "watch") if WATCH else ("hybrid", "pull", "notify", "event", "scout", "poll")


def run(mode, binary, *args, timeout=15):
    command = [ROOT / mode / binary, *map(str, args)]
    result = subprocess.run(command, capture_output=True, text=True, timeout=timeout)
    if result.returncode:
        raise RuntimeError((command, result.returncode, result.stderr))
    if binary == "db" and "reactor=1" not in result.stderr:
        print(mode, result.stderr, file=sys.stderr)
    return result.stdout.splitlines()


def order(rounds, modes=MODES):
    rng = random.Random(13700)
    for i in range(rounds):
        for mode in rng.sample(modes, len(modes)):
            yield i + 1, mode


def progress():
    yield "policy", "workers", "scenario", "completed", "children", "us"
    for mode in MODES:
        for n in (2, 4, 12):
            for line in run(mode, "probe", "progress", n, 10):
                yield mode, n, *line.split(",")
            try:
                run(mode, "probe", "scope", n, timeout=0.5)
            except subprocess.TimeoutExpired as error:
                if b"all parents started" not in (error.stdout or b""):
                    raise
                yield mode, n, "scope", 0, "", ""
            else:
                yield mode, n, "scope", 1, "", ""


def snapshot():
    yield "scenario", "method", "busy", "us"
    for line in run("hybrid", "snapshot"):
        yield line.split(",")


def limits():
    yield "workers", "scenario", "completed", "parents"
    for n in (2, 4, 12):
        for line in run("hybrid", "probe", "nested", n, 10):
            yield n, *line.split(",")
        for _ in range(10):
            run("hybrid", "probe", "scope_help", n, timeout=1)
            yield n, "scope_help", 1, n


def short_writes():
    # Keep the fully polled closed-loop workload bounded.
    yield "round", "policy", "sample", "ops_s", "p50_us", "p99_us", "p999_us", "p9999_us", "first_p95_us", "elapsed_us"
    for i, mode in order(5):
        for line in run(mode, "db", "write", 4, 256, 1)[1:]:
            yield i, mode, *line.split(",")


def throughput():
    yield "round", "policy", "scenario", "workers", "producers", "tasks_s"
    cases = [("external", 4, 1, 200000), ("external", 12, 1, 200000),
             ("external", 12, 4, 120000), ("local", 12, 1, 180000), ("fanout", 12, 1, 48000)]
    if WATCH:
        cases.append(("priority", 12, 1, 80000))
    for scenario, n, producers, tasks in cases:
        for i, mode in order(9):
            line, = run(mode, "bench", scenario, n, producers, tasks, 1, 2048)
            yield i, mode, scenario, n, producers, line.split("tasks_per_second=")[1]


def database():
    yield "round", "policy", "scenario", "sample", "ops_s", "p50_us", "p99_us", "p999_us", "p9999_us", "first_p95_us", "elapsed_us"
    for scenario, ops in (("read", 100000), ("write", 10000)):
        for i, mode in order(7, [m for m in MODES if m != "poll"]):
            rows = run(mode, "db", scenario, 4, ops, 2)
            for line in rows[1:]:
                yield i, mode, scenario, *line.split(",")


def latency():
    yield "round", "policy", "workers", "scenario", "external_us", "child_us"
    for n in (2, 12):
        for i, mode in order(3):
            for line in run(mode, "probe", "latency", n, 100):
                yield i, mode, n, *line.split(",")


def costs():
    yield "round", "policy", "workers", "scenario", "value"
    for i, mode in order(9):
        line, = run(mode, "probe", "chain", 4)
        yield i, mode, 4, *line.split(",")
    for n in (2, 12, 64):
        for i, mode in order(3):
            for line in run(mode, "probe", "cpu", n):
                yield i, mode, n, *line.split(",")


def chain():
    # Run separately with the CPU mask restricted to one thread per P-core.
    yield "round", "policy", "ns"
    for i, mode in order(15, (*MODES, "watch")):
        line, = run(mode, "probe", "chain", 4)
        yield i, mode, line.split(",")[1]


def main():
    tasks = (progress, throughput, database, latency, costs)
    if not WATCH:
        tasks = (snapshot, *tasks, limits, short_writes)
    selected = set(sys.argv[1:]) - {"--watch"}
    if not WATCH and "chain" in selected:
        tasks += (chain,)
    if selected - {task.__name__ for task in tasks}:
        sys.exit("unknown workload")
    for task in tasks:
        if selected and task.__name__ not in selected:
            continue
        print(task.__name__, flush=True)
        with (OUT / (task.__name__ + ".csv")).open("w", buffering=1) as file:
            csv.writer(file).writerows(task())
    print("done")


if __name__ == "__main__":
    main()
