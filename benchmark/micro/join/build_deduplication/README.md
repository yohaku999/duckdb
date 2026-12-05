# Join Build deduplication PoC microbenchmarks

These are ordinary DuckDB `.benchmark` files, registered in
`.github/regression/micro.csv` and executed by the existing Main → Regression →
Bench Micro CI job. No custom workflow, Python runner or runtime generation is
needed. Push the `join-dedup-bench` branch to the fork, or manually dispatch its
existing Main workflow with `duckdb_commit` set to the branch head. Manual
dispatch uses the same compatibility build selection as a push for this
experiment.

Each of 43 workloads has three files: `off`, `logical` and `physical`. Only the
43 `physical` files are registered for this measurement. Their
shared template sets the PoC mode in `init`, loads data outside the timed section,
executes the join, and checks its result using the standard benchmark runner.

The workloads cover:

- SEMI, ANTI and MARK joins, sweeping NDV from 10 to 2,000,000 at a fixed
  2,000,000 Build rows and 1,000,000 Probe rows.
- NDVs around the 16,384-slot cache capacity and the previous crossover regions.
- Cyclic, clustered, deterministically shuffled and skewed Build inputs with the
  same NDV. The skewed input starts with every distinct key and then favors zero.
- Build sizes of 200,000 and 20,000,000 at the same N/NDV ratio of 200, plus
  100,000 and 4,000,000 Probe rows at fixed Build size and NDV.
- Representative cases with the normal optimizer. Controlled cases disable
  Build-side swapping. The existing perfect integer join is INNER-only in this
  checkout; `perfect_ht_threshold` controls aggregate planning, not join lookup.

Probe keys alternate matching and nonmatching values. All three modes must
produce the same independently specified count. In the current `physical` mode,
eligible joins use `KEY_SET_JOIN`: a zero-aggregate `GroupedAggregateHashTable`
retains the distinct Build keys and is searched directly with `LookupGroups`.
Each sink worker builds its own table. Combine adopts the first table and merges
other workers' distinct keys into it; the final table is immutable during
parallel Probe. There is no subsequent generic `JoinHashTable` build or scan of
its saved Build rows. Build NULL presence is retained separately for MARK, and
probe NULLs never match under ordinary equality.

This direct-lookup PoC handles single integer-key or ordinary uncollated VARCHAR
`=` SEMI, ANTI and uncorrelated MARK joins. Other joins keep the existing path.
It is in-memory: there is no spill implementation, capacity cutoff or NDV activation heuristic.
`debug_force_external` and recursive/delim joins use the existing path. Local
Build and Probe are parallel, but merging local distinct sets is serialized.
Existing min/max runtime-filter pushdown is retained; JoinHashTable-specific
IN, Bloom and prefix-range filters and perfect hash join are not used by the new
operator. The controlled cases isolate the key-set comparison, while the natural
cases also measure these differences from the generic join path.

The Micro job compares `b15d8a65b71d134c0b9ff5a36ded0ab80d59f03d` against the
current commit with diagnostic counters disabled, using the same 43 workloads.
The standard Micro job uses two threads and a 6.5 GiB memory limit.

A separate **Join deduplication diagnostics** job uses the same current release
artifact and ordinary `.benchmark` files to compare approach 3 (`prefilter`) and
approach 4 (`keyset`) within one binary. `DUCKDB_JOIN_DEDUP_BACKEND=prefilter`
selects the preceding prefilter path. `DUCKDB_JOIN_DEDUP_PROFILE=1` enables
thread-local phase counters; both variables are experiment-only and unset in the
regular Micro job.

The diagnostic driver, `scripts/regression/profile_join_deduplication.py`, does
not replace the benchmark runner. It invokes that runner for cyclic SEMI, ANTI
and MARK workloads at NDV 10, 1,000 and 24,000 with one and two threads. Additional
NDV-10 `.benchmark` files disable join-filter pushdown to check whether SEMI's
probe filtering explains differences from ANTI/MARK. Data loading stays outside
the timed query, and the native runner still verifies each result.

Uninstrumented total times come from two alternating batches of five hot runs
per backend. Counters are collected separately with one warmup and five hot
runs, including Build key evaluation, hash computation, prefilter or set
insertion, saved-row counts, merge, index construction, Probe lookup, result
construction and dictionary/constant probe activation. Actual Probe input rows
are recorded as well. Counter durations sum elapsed worker-call times, so they
are not wall-clock query latency with two threads. Subphases overlap their
parent totals; finalize setup can include synchronous index construction.

`summary.md` appears in the diagnostic job summary. Raw logs and `summary.json`
are uploaded in the `join-dedup-diagnostics` artifact. Instrumentation overhead
can be checked against the separate uninstrumented totals. These diagnostics
locate work; they are not an additional performance gate.

For this fork experiment only, Main's existing `OVERRIDE_JOBS` selects the
required release/relassert builds and regression jobs. Its `base_hash` pins the
comparison to `b15d8a65b71d134c0b9ff5a36ded0ab80d59f03d`, the last uninstrumented
key-set join.
The Regression workflow honors an explicit base hash on fork pushes as well.
These experiment-specific CI selections should be removed before an upstream PR.

Results appear in GitHub Actions → Main → regression / Bench Micro → Run
regression benchmark. The log contains samples, per-query medians and the
comparison table. The existing regression criteria remain enabled, so an
experiment may report regressions or fail its aggregate gate while still
providing useful measurements. Inspect individual queries rather than relying
only on the aggregate result.

## Integer and VARCHAR NDV sweep: existing Hash Join and approaches 1, 3, 3-prime, 4 and 5

The **Join deduplication NDV sweep (semi/anti/mark)** jobs reuse the current
release artifact and native `.benchmark` files in `ndv_sweep/`. They measure the
following methods within the same binary on the same runner for each join type:

- Existing Hash Join: baseline with `join_build_deduplication='off'` for both key types.
  Logical DISTINCT, the prefilter and direct grouped-set lookup are disabled.
- 1: logical DISTINCT followed by the existing Hash Join.
- 3: a bounded, thread-local integer or string prefilter followed by the existing Hash Join.
- 3-prime: the same prefilter without the table-capacity and string-memory cutoffs,
  followed by the existing Hash Join. The set keeps growing until Build ends;
  allocator memory limits still apply and there is no spill implementation.
- 4: retain and directly probe a zero-aggregate grouped key set.
- 5: directly insert and probe an open-addressing integer/string key set.
  Duplicate keys do not allocate another entry or copy string bytes. This uses
  neither grouped-aggregate row storage nor JoinHashTable row storage.

Both integers and VARCHAR have six measured curves. Older runs used approach 3
as the ordinary VARCHAR Hash Join fallback; current runs execute the string prefilter.

The sweep uses NDV 10 (a low-NDV anchor), 24,000, 48,000, 96,000, 128,000,
192,000, 256,000, 512,000, 1,000,000, 1,500,000 and 2,000,000. Build has 2,000,000
rows, Probe has 1,000,000 rows, with two threads, a 6.5 GiB memory limit, cyclic
Build order and 50% matching Probe keys. The key types are BIGINT and zero-padded
24-byte decimal VARCHAR strings. The VARCHAR encoding is injective and exceeds
DuckDB's inline string capacity. Build-side swapping is disabled, as in the
previous controlled measurements. Other filters remain enabled.

Approach 3 retains the integer path and extends the same open-addressing table
to ordinary uncollated VARCHAR. String equality compares content, not addresses.
New non-inline strings are copied into a buffer-accounted StringHeap so cached
keys outlive the input batch. Table growth reuses the owned string references.
At the table capacity or string-memory limit the cache releases its storage and
passes subsequent rows to the existing Hash Join. The maximum table capacity
and half-full growth threshold are shared with the integer path.
`DUCKDB_JOIN_DEDUP_PREFILTER_UNBOUNDED=1` selects 3-prime, removing both cutoffs
while keeping the same initial capacity, half-full growth policy and key representation.
The sweep explicitly resets this flag to zero for every other method. The cutoffs
are part of this experiment, not existing DuckDB Hash Join behavior.
Approach 4 reuses aggregate-table string storage and comparison, including during
local-set merging.
Approach 5 is selected by `DUCKDB_JOIN_DEDUP_BACKEND=directset` with physical mode.
It reuses the existence-join execution pipeline and applicability checks of 4,
but replaces the grouped table with a dedicated open-addressing set. Workers
build local sets and merge them under the existing combine lock; Probe reads
the resulting set directly. Long strings are owned by the set and copied only
for a previously absent key in that set, including during merging. It has no
capacity cutoff or spill implementation. MARK retains NULL-presence information.

`scripts/regression/sweep_join_deduplication.py` orchestrates the native runner.
Each method receives two batches of five hot runs, each with untimed loading
and one warmup. The first method rotates across cases; the second batch reverses
the order. The reported median uses the ten unprofiled samples. Separate native
profiles at NDV 10 and 2,000,000 save and check that 1 uses HASH_GROUP_BY plus
HASH_JOIN, existing/3/3-prime use HASH_JOIN, and 4/5 use KEY_SET_JOIN. Separate
phase counters additionally require the `directset` backend to process all Build
rows for 5, distinguishing it from 4 despite their shared operator name. Those separate
approach-3 and 3-prime processes enable phase counters and verify that both key types enter
the prefilter, and that NDV 10 substantially reduces saved Build rows. The 3-prime
profiles also require all Build rows to pass through the prefilter at both endpoints
and bound saved rows by the number of distinct keys per worker. Counts
are included as `prefilter_validation` in JSON and retained with the raw logs.
These profile timings are excluded from the medians; the ten timing samples
per method have phase counters disabled.

Each job publishes a Markdown summary and a `join-dedup-ndv-sweep-<join>` artifact
with `summary.json`, `summary.csv`, `summary.md`, individual samples, raw logs,
endpoint plan profiles and PNG/SVG graphs. The graphs contain an explicit
baseline and approaches 1/3/3-prime/4/5 for both types. They cover
24k to 2 million NDV; separate `_full` graphs include the NDV-10 anchor.
`baseline_ms` is populated for both types in the CSV. Plotting runs after measurement,
using `scripts/regression/plot_join_deduplication_sweep.py`, so plotting and its
dependency installation are outside the timed benchmark processes.
No performance gate is applied to this comparison.
The previous Micro and diagnostic jobs remain available. All five methods are
still experiments on the old PoC base, not current upstream DuckDB.

The native benchmark files are checked in; CI does not generate SQL at runtime.
To regenerate them after changing the sweep definition, run:

```sh
python scripts/regression/sweep_join_deduplication.py --generate
```
