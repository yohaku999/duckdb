"""Diagnose the existing join-deduplication .benchmarks using one binary."""

import argparse
import json
import os
import re
import statistics
import subprocess
import tempfile
from collections import defaultdict
from pathlib import Path

from benchmark import create_isolated_benchmark_root, find_extension_directory


BUILD_ROWS = 2_000_000
PROFILE_RUNS = 5
TIMING_RUNS = 5
BACKENDS = ("prefilter", "keyset")
PROFILE_PREFIX = "JOIN_DEDUP_PROFILE\t"


def run_batch(runner, root, output, backend, threads, benchmark, label, profile):
    target = output / label
    target.mkdir(parents=True)
    timings_path = target / "timings.txt"
    environment = os.environ.copy()
    environment["DUCKDB_JOIN_DEDUP_BACKEND"] = backend
    environment["DUCKDB_JOIN_DEDUP_PROFILE"] = "1" if profile else "0"
    extension_directory = find_extension_directory(str(runner))
    if extension_directory:
        environment["DUCKDB_BENCHMARK_EXTENSION_DIRECTORY"] = extension_directory
    runs = PROFILE_RUNS if profile else TIMING_RUNS
    command = [
        str(runner),
        benchmark,
        f"--threads={threads}",
        "--memory_limit=6.5GiB",
        "--root-dir",
        str(root),
        "--timed-runs",
        str(runs),
        f"--out={timings_path}",
    ]
    process = subprocess.run(
        command, env=environment, capture_output=True, text=True, timeout=600
    )
    (target / "stdout.txt").write_text(process.stdout)
    (target / "stderr.txt").write_text(process.stderr)
    if process.returncode or any(
        word in process.stderr for word in ("INCORRECT", "TIMEOUT")
    ):
        raise RuntimeError(
            f"Diagnostic benchmark failed: {label}\n{process.stderr[-4000:]}"
        )
    timings = [
        float(line) for line in timings_path.read_text().splitlines() if line.strip()
    ]
    if len(timings) != runs:
        raise RuntimeError(f"Expected {runs} timings for {label}, got {len(timings)}")
    stages = defaultdict(lambda: {"ns": 0, "rows": 0, "calls": 0})
    for line in process.stderr.splitlines():
        if PROFILE_PREFIX not in line:
            continue
        record = json.loads(line.split(PROFILE_PREFIX, 1)[1])
        if record["backend"] != backend:
            raise RuntimeError(f"Unexpected backend in {label}: {record['backend']}")
        for stage, values in record["stages"].items():
            key = f"{record['owner']}:{stage}"
            for metric, value in values.items():
                stages[key][metric] += value
    if not profile:
        if stages:
            raise RuntimeError(
                "Phase instrumentation unexpectedly enabled in timing run"
            )
        return timings, None
    queries = stages["sink:sink_total"]["rows"] / BUILD_ROWS
    if queries != runs + 1:
        raise RuntimeError(
            f"Expected {runs + 1} profiled queries including warmup, got {queries} in {label}"
        )
    if not stages["probe:probe_total"]["calls"]:
        raise RuntimeError(f"Missing probe counters in {label}")
    normalized = {
        stage: {
            "worker_ms_per_query": values["ns"] / queries / 1e6,
            "rows_per_query": values["rows"] / queries,
            "calls_per_query": values["calls"] / queries,
        }
        for stage, values in stages.items()
    }
    return timings, normalized


def cases():
    for threads in (1, 2):
        for ndv in (10, 1000, 24000):
            for join in ("semi", "anti", "mark"):
                yield join, ndv, threads, "controlled"
        for join in ("semi", "anti", "mark"):
            yield join, 10, threads, "no_join_filters"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--runner", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    runner = args.runner.resolve()
    output = args.output.resolve()
    output.mkdir(parents=True, exist_ok=True)
    results = []
    notes = (
        "Uninstrumented timings use two interleaved batches of five hot runs per backend. "
        "Phase counters come from a separate profiled process (one warmup plus five hot runs). "
        "Phase times sum elapsed durations across worker calls; with two threads they are not wall-clock latency. "
        "Subphases nest inside totals and must not be added to those totals. "
        "Finalize setup may include synchronous index construction. No performance gate is applied to this diagnostic."
    )
    print(notes, flush=True)
    with tempfile.TemporaryDirectory(prefix="join-dedup-profile-") as temporary:
        root = Path(temporary) / "root"
        create_isolated_benchmark_root(Path.cwd(), root)
        for case_index, (join, ndv, threads, filters) in enumerate(cases()):
            name = f"{join}_n2000000_p1000000_d{ndv}_cyclic_{filters}_physical"
            benchmark = f"benchmark/micro/join/build_deduplication/{name}.benchmark"
            case_name = f"{name}_t{threads}"
            print(f"Diagnosing {case_name}", flush=True)
            measurements = {backend: {"timings": []} for backend in BACKENDS}
            for batch in range(2):
                order = (
                    BACKENDS
                    if (case_index + batch) % 2 == 0
                    else tuple(reversed(BACKENDS))
                )
                for backend in order:
                    timings, _ = run_batch(
                        runner,
                        root,
                        output,
                        backend,
                        threads,
                        benchmark,
                        f"{case_name}/{backend}/timing{batch}",
                        False,
                    )
                    measurements[backend]["timings"].extend(timings)
            for backend in BACKENDS:
                profiled_timings, phases = run_batch(
                    runner,
                    root,
                    output,
                    backend,
                    threads,
                    benchmark,
                    f"{case_name}/{backend}/phases",
                    True,
                )
                measurements[backend]["phases"] = phases
                measurements[backend]["profiled_median_ms"] = (
                    statistics.median(profiled_timings) * 1000
                )
                measurements[backend]["median_ms"] = (
                    statistics.median(measurements[backend].pop("timings")) * 1000
                )
            result = {
                "join": join,
                "ndv": ndv,
                "threads": threads,
                "filters": filters,
                "backends": measurements,
            }
            results.append(result)
            print("JOIN_DEDUP_CASE\t" + json.dumps(result), flush=True)
            (output / "summary.json").write_text(
                json.dumps({"notes": notes, "results": results}, indent=2)
            )

    table = [
        "| JOIN | NDV | Threads | Filters | 3 ms | 4 ms | Change | Build worker 3/4 ms | Probe worker 3/4 ms | Probe rows 3/4 |",
        "|---|---:|---:|---|---:|---:|---:|---:|---:|---:|",
    ]
    for result in results:
        old, new = (result["backends"][backend] for backend in BACKENDS)
        build = [
            entry["phases"]["sink:sink_total"]["worker_ms_per_query"]
            for entry in (old, new)
        ]
        probe = [
            entry["phases"]["probe:probe_total"]["worker_ms_per_query"]
            for entry in (old, new)
        ]
        rows = [
            entry["phases"]["probe:probe_total"]["rows_per_query"]
            for entry in (old, new)
        ]
        table.append(
            f"| {result['join']} | {result['ndv']} | {result['threads']} | {result['filters']} | "
            f"{old['median_ms']:.3f} | {new['median_ms']:.3f} | "
            f"{(new['median_ms'] / old['median_ms'] - 1) * 100:+.1f}% | "
            f"{build[0]:.3f}/{build[1]:.3f} | {probe[0]:.3f}/{probe[1]:.3f} | {rows[0]:.0f}/{rows[1]:.0f} |"
        )
    markdown = notes + "\n\n" + "\n".join(table) + "\n"
    print(markdown, flush=True)
    (output / "summary.md").write_text(markdown)
    if os.environ.get("GITHUB_STEP_SUMMARY"):
        with open(os.environ["GITHUB_STEP_SUMMARY"], "a") as summary:
            summary.write(markdown)


if __name__ == "__main__":
    main()
