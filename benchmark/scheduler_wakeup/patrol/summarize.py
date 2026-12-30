"""Check the complete patrol dataset and print medians for each configuration."""
import csv
import math
import statistics
import sys
from collections import defaultdict
from pathlib import Path

ROOT = Path(sys.argv[1] if len(sys.argv) > 1 else "build/patrol/results")
PRESSURE = ("dispatch_ms checks wake_attempts max_gap_us probe_count during_dispatch "
            "p50_us p99_us max_us high_p99_us low_p99_us drain_us extra_wakes")
# A row in latency.csv is one request. In the pressure suites one row is
# an independent trial, with the per-request quantiles already computed.
CONFIG = {
    "cpu": (150, "workers scenario", "percent"),
    "standby": (20, "workers scenario", "percent"),
    "latency": (3600, "workers scenario", "external_us child_us"),
    "throughput": (270, "scenario producers", "tasks_s"),
    "priority": (72, "producers", "tasks_s"),
    "pressure": (135, "scenario", PRESSURE),
    "tuning": (108, "scenario", PRESSURE),
    "sustained": (28, "scenario", PRESSURE),
    "capacity": (28, "scenario", PRESSURE),
    "lock": (120, "", "checks during_lock start_us lock_us"),
    "transitions": (22, "scenario", "samples checks parks resumes misses"),
    "blocked": (60, "scenario", "ok completed_children elapsed_us"),
    "database": (112, "scenario", "ops_s p99_us"),
}


def check(name, row):
    if name in ("pressure", "tuning", "sustained", "capacity"):
        expected = 1048576 if name in ("sustained", "capacity") else 65536
        if int(row["completed"]) != expected or int(row["dispatched"]) != expected:
            raise ValueError(("incomplete dispatch", row))
        if not 0 < int(row["probe_count"]) or int(row["during_dispatch"]) > int(row["probe_count"]):
            raise ValueError(("bad probe count", row))
    if name == "transitions" and row["scenario"] != "idle":
        if int(row["samples"]) != 200 or int(row["misses"]):
            raise ValueError(("missed transition", row))


def report(name, size, keys, fields):
    groups = defaultdict(list)
    with (ROOT / (name + ".csv")).open() as file:
        for row in csv.DictReader(file):
            check(name, row)
            groups[tuple(row[k] for k in [*keys.split(), "policy"])].append(row)
    if sum(map(len, groups.values())) != size:
        raise ValueError(("unexpected row count", name))
    print(name, *keys.split(), "policy", "n", *fields.split(),
          "external_p99_us child_p99_us" if name == "latency" else "")
    for key, rows in sorted(groups.items()):
        values = []
        tails = []
        for field in fields.split():
            series = sorted(float(r[field]) for r in rows)
            total = field in ("during_lock", "ok")
            values.append(round(sum(series) if total else statistics.median(series), 3))
            if name == "latency":
                tails.append(series[math.ceil(.99 * len(series)) - 1])
        print(*key, len(rows), *values, *tails)


if __name__ == "__main__":
    for dataset, args in CONFIG.items():
        report(dataset, *args)
