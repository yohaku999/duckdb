"""Compare existing Hash Join and approaches 1, 3, 3-prime, 4 and 5 using native .benchmark files."""

import argparse
import csv
import json
import math
import os
import statistics
import subprocess
import tempfile
from pathlib import Path

from benchmark import create_isolated_benchmark_root, find_extension_directory


BUILD_ROWS = 2_000_000
PROBE_ROWS = 1_000_000
NDVS = (10, 24_000, 48_000, 96_000, 128_000, 192_000, 256_000, 512_000, 1_000_000, 1_500_000, 2_000_000)
KEY_TYPES = ("bigint", "varchar")
JOINS = ("semi", "anti", "mark")
METHODS = ("baseline", "one", "three", "three_prime", "four", "five")
MODES = {
    "baseline": "off",
    "one": "logical",
    "three": "physical",
    "three_prime": "physical",
    "four": "physical",
    "five": "physical",
}
BACKENDS = {
    "baseline": "keyset",
    "one": "keyset",
    "three": "prefilter",
    "three_prime": "prefilter",
    "four": "keyset",
    "five": "directset",
}
PREFILTER_METHODS = ("three", "three_prime")
BENCHMARK_DIRECTORY = Path("benchmark/micro/join/build_deduplication/ndv_sweep")
TEMPLATE = "benchmark/micro/join/build_deduplication/ndv_sweep.benchmark.in"
QUERIES = {
    "semi": "SELECT count(*) FROM probe p SEMI JOIN build b USING (k)",
    "anti": "SELECT count(*) FROM probe p ANTI JOIN build b USING (k)",
    "mark": "SELECT sum(CASE WHEN k IN (SELECT k FROM build) THEN 1 ELSE 0 END) FROM probe",
}


def benchmark_path(join, key_type, ndv, mode):
    return BENCHMARK_DIRECTORY / f"{join}_{key_type}_n2000000_p1000000_d{ndv}_cyclic_{mode}.benchmark"


def generate_benchmarks():
    BENCHMARK_DIRECTORY.mkdir(parents=True, exist_ok=True)
    generated = 0
    for join in JOINS:
        for key_type in KEY_TYPES:
            for ndv in NDVS:
                build = f"i % {ndv}"
                probe = f"((i // 2 * 15485863) % {ndv}) + (i % 2) * {ndv}"
                if key_type == "varchar":
                    build = f"lpad(CAST(({build}) AS VARCHAR), 24, '0')"
                    probe = f"lpad(CAST(({probe}) AS VARCHAR), 24, '0')"
                modes = dict.fromkeys(MODES[method] for method in METHODS)
                for mode in modes:
                    path = benchmark_path(join, key_type, ndv, mode)
                    text = (
                        f"# name: {path.as_posix()}\n"
                        f"# description: {join}, {key_type}, NDV {ndv}, {mode}\n"
                        "# group: [ndv_sweep]\n\n"
                        f"template {TEMPLATE}\n"
                        f"MODE={mode}\n"
                        f"BUILD_EXPRESSION={build}\n"
                        f"PROBE_EXPRESSION={probe}\n"
                        f"QUERY={QUERIES[join]}\n"
                    )
                    path.write_text(text)
                    generated += 1
    print(f"Generated {generated} native .benchmark files")


def operators(value):
    result = set()
    if isinstance(value, dict):
        name = value.get("operator_name", value.get("name"))
        if isinstance(name, str):
            result.add(name.strip())
        for child in value.values():
            result.update(operators(child))
    elif isinstance(value, list):
        for child in value:
            result.update(operators(child))
    return result


def read_operators(path):
    text = path.read_text()
    decoder = json.JSONDecoder()
    result = set()
    while text.strip():
        record, end = decoder.raw_decode(text.lstrip())
        result.update(operators(record))
        text = text.lstrip()[end:]
    return result


def run_batch(args, root, target, benchmark, method, profile=False):
    target.mkdir(parents=True)
    timings_path = target / "timings.txt"
    environment = os.environ.copy()
    environment["DUCKDB_JOIN_DEDUP_BACKEND"] = BACKENDS[method]
    environment["DUCKDB_JOIN_DEDUP_PREFILTER_UNBOUNDED"] = "1" if method == "three_prime" else "0"
    instrument_phases = profile and method in PREFILTER_METHODS + ("five",)
    environment["DUCKDB_JOIN_DEDUP_PROFILE"] = "1" if instrument_phases else "0"
    extension_directory = find_extension_directory(str(args.runner))
    if extension_directory:
        environment["DUCKDB_BENCHMARK_EXTENSION_DIRECTORY"] = extension_directory
    runs = 1 if profile else args.runs
    command = [
        str(args.runner),
        benchmark.as_posix(),
        f"--threads={args.threads}",
        "--memory_limit=6.5GiB",
        "--root-dir",
        str(root),
        "--timed-runs",
        str(runs),
        f"--out={timings_path}",
    ]
    if profile:
        command.extend(["--profile", f"--log={target / 'profiles.json'}"])
    try:
        process = subprocess.run(command, env=environment, capture_output=True, text=True, timeout=600)
    except subprocess.TimeoutExpired as error:
        for name, value in (("stdout", error.stdout), ("stderr", error.stderr)):
            text = value.decode(errors="replace") if isinstance(value, bytes) else value or ""
            (target / f"{name}.txt").write_text(text)
        raise
    (target / "stdout.txt").write_text(process.stdout)
    (target / "stderr.txt").write_text(process.stderr)
    if process.returncode or not timings_path.exists():
        raise RuntimeError(f"Benchmark failed: {target}\n{process.stderr[-4000:]}")
    try:
        timings = [float(line) for line in timings_path.read_text().splitlines() if line.strip()]
    except ValueError as error:
        raise RuntimeError(f"Benchmark reported an error: {target}\n{process.stderr[-4000:]}") from error
    if len(timings) != runs or any(not math.isfinite(value) or value <= 0 for value in timings):
        raise RuntimeError(f"Expected {runs} positive timings for {target}, got {timings}")
    if not instrument_phases and "JOIN_DEDUP_PROFILE\t" in process.stderr:
        raise RuntimeError(f"Unexpected phase instrumentation in timing run: {target}")
    return timings


def check_plan(args, root, output, join, key_type, ndv, method):
    benchmark = benchmark_path(join, key_type, ndv, MODES[method])
    target = output / "plans" / f"{join}_{key_type}_d{ndv}" / method
    run_batch(args, root, target, benchmark, method, profile=True)
    names = read_operators(target / "profiles.json")
    expected = {"KEY_SET_JOIN"} if method in ("four", "five") else {"HASH_JOIN"}
    if method == "one":
        expected.add("HASH_GROUP_BY")
    if not expected.issubset(names) or (method not in ("four", "five") and "KEY_SET_JOIN" in names):
        raise RuntimeError(f"Unexpected plan for {method}/{key_type}: expected {expected}, got {names}")
    if method != "one" and "HASH_GROUP_BY" in names:
        raise RuntimeError(f"Unexpected DISTINCT for {method}/{key_type}: {names}")
    validation = None
    if method == "five":
        records = [
            json.loads(line.split("JOIN_DEDUP_PROFILE\t", 1)[1])
            for line in (target / "stderr.txt").read_text().splitlines()
            if "JOIN_DEDUP_PROFILE\t" in line
        ]
        direct_inserts = sum(
            record["stages"].get("build_insert", {}).get("rows", 0)
            for record in records
            if record["backend"] == "directset" and record["owner"] == "sink"
        )
        if direct_inserts != 2 * BUILD_ROWS:
            raise RuntimeError(f"Direct key set backend did not process the full Build: {direct_inserts}")
        retained_keys = sum(
            record["stages"].get("finalize_setup", {}).get("rows", 0)
            for record in records
            if record["backend"] == "directset" and record["owner"] == "global"
        )
        if retained_keys != 2 * ndv:
            raise RuntimeError(f"Direct key set retained an unexpected number of keys: {retained_keys}")
    if method in PREFILTER_METHODS:
        stages = {}
        prefix = "JOIN_DEDUP_PROFILE\t"
        for line in (target / "stderr.txt").read_text().splitlines():
            if prefix not in line:
                continue
            record = json.loads(line.split(prefix, 1)[1])
            if record["backend"] != "prefilter" or record["owner"] != "table":
                continue
            for name, values in record["stages"].items():
                stages[name] = stages.get(name, 0) + values["rows"]
        dedup_rows = stages.get("build_dedup", 0)
        saved_rows = stages.get("build_append", 0)
        if dedup_rows == 0:
            raise RuntimeError(f"Prefilter did not run for {join}/{key_type}/NDV {ndv}")
        if ndv == 10 and not 0 < saved_rows < dedup_rows / 100:
            raise RuntimeError(f"Prefilter did not reduce saved rows at NDV 10: {stages}")
        if method == "three_prime":
            if dedup_rows != 2 * BUILD_ROWS:
                raise RuntimeError(f"Unbounded prefilter did not process the full Build: {stages}")
            if not 0 < saved_rows <= 2 * args.threads * ndv:
                raise RuntimeError(f"Unbounded prefilter retained too many Build rows: {stages}")
        validation = {
            "dedup_input_rows": dedup_rows,
            "saved_build_rows": saved_rows,
            "unbounded": method == "three_prime",
        }
        (target / "prefilter_validation.json").write_text(json.dumps(validation, indent=2))
    return sorted(names), validation


def save_results(output, metadata, results):
    (output / "summary.json").write_text(json.dumps({"metadata": metadata, "results": results}, indent=2))
    with (output / "summary.csv").open("w", newline="") as target:
        writer = csv.writer(target)
        writer.writerow(
            ("join", "key_type", "ndv", "threads") + tuple(f"{method}_ms" for method in METHODS) + ("three_path",)
        )
        for result in results:
            writer.writerow(
                [result[key] for key in ("join", "key_type", "ndv", "threads")]
                + [result["methods"].get(method, {}).get("median_ms", "") for method in METHODS]
                + [result["methods"]["three"]["path"]]
            )
    lines = [
        metadata["notes"],
        "",
        "| JOIN | Key | NDV | Threads | Existing ms | 1 ms | 3 ms | 3′ ms | 4 ms | 5 ms | 3 path |",
        "|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---|",
    ]
    for result in results:
        timings = " | ".join(
            f"{result['methods'][method]['median_ms']:.3f}" if method in result["methods"] else "—"
            for method in METHODS
        )
        lines.append(
            f"| {result['join']} | {result['key_type']} | {result['ndv']} | {result['threads']} | "
            f"{timings} | {result['methods']['three']['path']} |"
        )
    markdown = "\n".join(lines) + "\n"
    (output / "summary.md").write_text(markdown)
    return markdown


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--generate", action="store_true", help="Regenerate the checked-in .benchmark files only")
    parser.add_argument("--runner", type=Path)
    parser.add_argument("--output", type=Path)
    parser.add_argument("--join", choices=JOINS)
    parser.add_argument("--threads", type=int, default=2)
    parser.add_argument("--runs", type=int, default=5)
    args = parser.parse_args()
    if args.generate:
        generate_benchmarks()
        return
    if not args.runner or not args.output:
        parser.error("--runner and --output are required unless --generate is used")
    if args.threads <= 0 or args.runs <= 0:
        parser.error("--threads and --runs must be positive")
    args.runner = args.runner.resolve()
    output = args.output.resolve()
    output.mkdir(parents=True, exist_ok=True)
    metadata = {
        "commit": os.environ.get("GITHUB_SHA"),
        "build_rows": BUILD_ROWS,
        "probe_rows": PROBE_ROWS,
        "threads": args.threads,
        "memory_limit": "6.5GiB",
        "ndvs": NDVS,
        "varchar_length": 24,
        "methods_by_key_type": {key_type: METHODS for key_type in KEY_TYPES},
        "notes": (
            f"Same binary and runner for existing Hash Join and approaches 1/3/3-prime/4/5; two batches of {args.runs} "
            "hot runs per method "
            "with reversed method order in the second batch and rotating first method across cases. "
            "Each batch has its own untimed data loading and one warmup. Medians use unprofiled samples only. "
            "Approach 1 inserts logical DISTINCT; approach 3 uses a bounded integer or string prefilter; "
            "approach 3-prime uses the same prefilter without table-capacity or string-memory cutoffs "
            "and grows until the Build ends (allocator memory limits still apply); "
            "approach 4 directly probes a retained grouped key set; approach 5 directly stores and probes "
            "unique keys in an open-addressing set, without a grouped or JoinHashTable row store. Both BIGINT and VARCHAR measure "
            "an explicit baseline with join_build_deduplication='off', disabling all experimental approaches. "
            "VARCHAR keys are zero-padded 24-byte decimal strings. Build-side swapping is disabled. "
            "Plan profiles are collected separately at NDV 10 and 2000000; their times are excluded. "
            "Those separate approach-3/3-prime processes also collect phase counters to verify that the prefilter runs "
            "for both types and reduces saved Build rows at NDV 10. Approach 3-prime must process all Build rows "
            "at both profile endpoints. Timed batches have phase counters disabled. "
            "These are experiments on the old PoC base, not a comparison with current upstream DuckDB."
        ),
    }
    print(metadata["notes"], flush=True)
    results = []
    save_results(output, metadata, results)
    with tempfile.TemporaryDirectory(prefix="join-dedup-sweep-") as temporary:
        root = Path(temporary) / "root"
        create_isolated_benchmark_root(Path.cwd(), root)
        joins = (args.join,) if args.join else JOINS
        for join in joins:
            for ndv_index, ndv in enumerate(NDVS):
                for key_index, key_type in enumerate(KEY_TYPES):
                    name = f"{join}_{key_type}_d{ndv}"
                    print(f"Measuring {name}", flush=True)
                    methods = METHODS
                    measurements = {method: {"samples_seconds": []} for method in methods}
                    offset = (ndv_index + key_index) % len(methods)
                    order = methods[offset:] + methods[:offset]
                    for batch in range(2):
                        for method in order if batch == 0 else reversed(order):
                            benchmark = benchmark_path(join, key_type, ndv, MODES[method])
                            timings = run_batch(args, root, output / name / method / f"batch{batch}", benchmark, method)
                            measurements[method]["samples_seconds"].extend(timings)
                    for method in methods:
                        entry = measurements[method]
                        entry["median_ms"] = statistics.median(entry["samples_seconds"]) * 1000
                        entry["path"] = {
                            "baseline": "Hash Join (optimization off)",
                            "one": "logical DISTINCT + Hash Join",
                            "three": (
                                "integer prefilter + Hash Join"
                                if key_type == "bigint"
                                else "string prefilter + Hash Join"
                            ),
                            "three_prime": "unbounded key prefilter + Hash Join",
                            "four": "grouped key set lookup",
                            "five": "direct open-addressing key set lookup",
                        }[method]
                        if ndv in (NDVS[0], NDVS[-1]):
                            plan_operators, validation = check_plan(args, root, output, join, key_type, ndv, method)
                            entry["plan_operators"] = plan_operators
                            if validation:
                                entry["prefilter_validation"] = validation
                    result = {
                        "join": join,
                        "key_type": key_type,
                        "ndv": ndv,
                        "threads": args.threads,
                        "methods": measurements,
                    }
                    results.append(result)
                    save_results(output, metadata, results)
                    print("JOIN_DEDUP_SWEEP\t" + json.dumps(result), flush=True)
    markdown = save_results(output, metadata, results)
    print(markdown, flush=True)
    if os.environ.get("GITHUB_STEP_SUMMARY"):
        with open(os.environ["GITHUB_STEP_SUMMARY"], "a") as summary:
            summary.write(markdown)


if __name__ == "__main__":
    main()
