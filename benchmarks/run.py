"""Run the release probe three times, preserving raw output even on failure."""

import csv
from datetime import datetime, timezone
from math import ceil
from pathlib import Path
import subprocess


def main():
    root = Path(__file__).resolve().parents[1]
    revision = subprocess.check_output(
        ["git", "rev-parse", "HEAD"], cwd=root, text=True
    ).strip()
    now = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
    output = root / "benchmarks" / "runs" / now
    output.mkdir(parents=True)
    print(f"HEAD {revision} | {output.relative_to(root)}", flush=True)
    for run in range(1, 4):
        path = output / f"run-{run}.csv"
        with path.open("x") as raw:
            subprocess.run(
                ["cargo", "run", "--quiet", "--locked", "--release", "-p", "probe"],
                cwd=root, stdout=raw, timeout=60, check=True,
            )
        with path.open(newline="") as raw:
            rows = list(csv.reader(raw))
        if not rows or rows[0] != ["sample", "micros"]:
            raise ValueError(f"Invalid CSV header in {path.name}")
        if [int(row[0]) for row in rows[1:]] != list(range(1, 101)):
            raise ValueError(f"Missing or unordered samples in {path.name}")
        samples = sorted(int(micros) for _, micros in rows[1:])
        if samples[0] < 0:
            raise ValueError(f"Invalid sample set in {path.name}")
        values = [samples[ceil(len(samples) * p / 100) - 1] for p in (50, 95, 99)]
        print(f"{path.name}: p50/p95/p99 (µs):", *values)


if __name__ == "__main__":
    main()
