"""Plot native join-deduplication sweeps for integer and string keys."""

import argparse
import json
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.lines import Line2D
from matplotlib.ticker import FixedLocator, FuncFormatter


STYLES = {
    "baseline": ("#475569", "x", "Existing Hash Join (PoC OFF)"),
    "one": ("#7c3aed", "D", "1: DISTINCT + Hash Join"),
    "three": ("#2563eb", "o", "3: Key prefilter + Hash Join"),
    "three_prime": ("#059669", "^", "3-prime: No cutoff + Hash Join"),
    "four": ("#d97706", "s", "4: Grouped key-set lookup"),
    "five": ("#dc2626", "P", "5: Direct key-set lookup"),
}


def ndv_label(value, position=None):
    if value >= 1_000_000:
        return f"{value / 1_000_000:g}M"
    if value >= 1000:
        return f"{value / 1000:g}k"
    return f"{value:g}"


def draw(records, metadata, output, minimum_ndv):
    joins = [join for join in ("semi", "anti", "mark") if any(record["join"] == join for record in records)]
    present = {method for record in records for method in record["methods"]}
    width = max(8, len(joins) * 4.8)
    fig, axes = plt.subplots(2, len(joins), figsize=(width, 8.8), squeeze=False)
    fig.subplots_adjust(left=0.09, right=0.97, bottom=0.18, top=0.69, hspace=0.5, wspace=0.25)
    method_names = {"one": "1", "three": "3", "three_prime": "3-prime", "four": "4", "five": "5"}
    title_methods = " / ".join(name for method, name in method_names.items() if method in present)
    fig.suptitle(
        f"Join build deduplication: existing Hash Join vs {title_methods}", x=0.09, y=0.98, ha="left", fontsize=15
    )
    fig.text(
        0.09,
        0.935,
        f"Build {metadata['build_rows']:,} / Probe {metadata['probe_rows']:,} / "
        f"threads {metadata['threads']} / unprofiled medians / lower is faster",
        fontsize=9,
    )
    handles = [
        Line2D([0], [0], color=color, marker=marker, linewidth=2, label=label)
        for method, (color, marker, label) in STYLES.items()
        if method in present
    ]
    fig.legend(handles=handles, loc="upper left", bbox_to_anchor=(0.075, 0.905), frameon=False, fontsize=9)
    for row_index, key_type in enumerate(("bigint", "varchar")):
        for column_index, join in enumerate(joins):
            ax = axes[row_index, column_index]
            selected = sorted(
                (
                    record
                    for record in records
                    if record["join"] == join and record["key_type"] == key_type and record["ndv"] >= minimum_ndv
                ),
                key=lambda record: record["ndv"],
            )
            if not selected:
                raise ValueError(f"No data for {join}/{key_type} at NDV >= {minimum_ndv}")
            for method, (color, marker, _) in STYLES.items():
                values = [record for record in selected if method in record["methods"]]
                if not values:
                    continue
                ax.plot(
                    [record["ndv"] for record in values],
                    [record["methods"][method]["median_ms"] for record in values],
                    color=color,
                    marker=marker,
                    markersize=4,
                    linewidth=1.8,
                    linestyle=(
                        "--"
                        if method == "three"
                        and any("fallback" in record["methods"][method].get("path", "").lower() for record in values)
                        else "-"
                    ),
                )
            ax.set_xscale("log")
            ax.set_xlim(selected[0]["ndv"] * 0.8, selected[-1]["ndv"] * 1.25)
            ax.set_ylim(bottom=0)
            ticks = (10, 24000, 96000, 256000, 1000000, 2000000)
            ax.xaxis.set_major_locator(FixedLocator([value for value in ticks if value >= minimum_ndv]))
            ax.xaxis.set_major_formatter(FuncFormatter(ndv_label))
            ax.minorticks_off()
            ax.grid(axis="y", color="#e2e8f0")
            ax.set_axisbelow(True)
            ax.spines["top"].set_visible(False)
            ax.spines["right"].set_visible(False)
            ax.set_title(f"{join.upper()} / {'BIGINT' if key_type == 'bigint' else 'VARCHAR (24 bytes)'}", loc="left")
            ax.set_xlabel("Build NDV (log scale)", fontsize=9)
            if column_index == 0:
                ax.set_ylabel("Median query time (ms)")
    legacy_fallback = any(
        "fallback" in record["methods"].get("three", {}).get("path", "").lower() for record in records
    )
    if legacy_fallback:
        note = "Dashed approach 3 is ordinary Hash Join in this older VARCHAR run (no string prefilter)."
    elif "five" in present:
        note = "3 is bounded; 3-prime has no cutoff; 5 directly probes its key set (BIGINT and VARCHAR)."
    elif "three_prime" in present:
        note = "3 is bounded; 3-prime retains all thread-local keys without a cutoff (BIGINT and VARCHAR)."
    else:
        note = "Approach 3 uses bounded thread-local key sets for both BIGINT and VARCHAR."
    fig.text(0.09, 0.105, note, fontsize=9)
    fig.text(0.09, 0.075, "Same binary and runner within each JOIN job. Lines connect measured NDVs.", fontsize=9)
    fig.text(0.09, 0.045, "Old PoC base; not a comparison with current upstream DuckDB.", fontsize=9)
    suffix = "_full" if minimum_ndv == 10 else ""
    for extension in ("png", "svg"):
        path = output / f"ndv_comparison{suffix}.{extension}"
        fig.savefig(path, dpi=160)
        print(path)
    plt.close(fig)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--inputs", nargs="+", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    records = []
    metadata = None
    for path in args.inputs:
        payload = json.loads(path.read_text())
        current_metadata = payload.get("metadata", payload)
        if metadata is not None:
            for key in ("commit", "build_rows", "probe_rows", "threads"):
                if current_metadata.get(key) != metadata.get(key):
                    raise ValueError(f"Mismatched {key} in {path}")
        metadata = current_metadata
        records.extend(payload.get("results", payload.get("records", [])))
    if not records:
        raise ValueError("No sweep results")
    keys = [(record["join"], record["key_type"], record["ndv"]) for record in records]
    if len(keys) != len(set(keys)):
        raise ValueError("Duplicate sweep cases")
    args.output.mkdir(parents=True, exist_ok=True)
    draw(records, metadata, args.output, 24000)
    draw(records, metadata, args.output, 10)


if __name__ == "__main__":
    main()
