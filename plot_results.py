\
import argparse
from pathlib import Path

import pandas as pd
import matplotlib.pyplot as plt


SCALE_ORDER = {"S": 1, "M": 2, "L": 3}


def savefig(path: Path):
    path.parent.mkdir(parents=True, exist_ok=True)
    plt.tight_layout()
    plt.savefig(path, dpi=200)
    plt.close()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("runs_csv", help="Path to results/runs.csv")
    ap.add_argument("--outdir", default="results", help="Base results directory")
    args = ap.parse_args()

    runs_csv = Path(args.runs_csv)
    outdir = Path(args.outdir)
    plots_dir = outdir / "plots"
    plots_dir.mkdir(parents=True, exist_ok=True)

    # Skip the meta row (starts with #meta)
    df = pd.read_csv(runs_csv)
    df = df[df["ts_utc"] != "#meta"].copy()

    df["scale_rank"] = df["scale"].map(SCALE_ORDER).fillna(999).astype(int)
    for c in ["seconds", "throughput_ops_s", "p50_ms", "p95_ms", "p99_ms"]:
        df[c] = pd.to_numeric(df[c], errors="coerce")

    # Summary
    grp = ["db", "scale", "scale_rank", "op"]
    summ = (df.groupby(grp, as_index=False)
              .agg(throughput_ops_s=("throughput_ops_s", "mean"),
                   seconds=("seconds", "mean"),
                   p50_ms=("p50_ms", "mean"),
                   p95_ms=("p95_ms", "mean"),
                   p99_ms=("p99_ms", "mean"),
                   n_runs=("run_id", "nunique"))
              .sort_values(["op", "db", "scale_rank"]))
    summ.to_csv(outdir / "summary.csv", index=False)
    print(f"Wrote: {outdir/'summary.csv'}")

    # Plot 1: Ingest throughput vs scale (bar)
    ingest = summ[summ["op"] == "ingest_insert"].copy().sort_values(["scale_rank", "db"])
    if not ingest.empty:
        pivot = ingest.pivot(index="scale", columns="db", values="throughput_ops_s").reindex(["S","M","L"])
        pivot.plot(kind="bar")
        plt.xlabel("Dataset scale")
        plt.ylabel("Insert throughput (ops/sec)")
        plt.title("Insert Throughput (MongoDB vs MySQL)")
        savefig(plots_dir / "insert_throughput.png")

    # Plots per query: p95 latency vs scale
    query_ops = ["q_range", "q_latest_many", "q_avg_per_minute", "q_topk"]
    for op in query_ops:
        q = summ[summ["op"] == op].copy()
        if q.empty:
            continue
        for db in q["db"].unique():
            sub = q[q["db"] == db].sort_values("scale_rank")
            plt.plot(sub["scale"], sub["p95_ms"], marker="o", label=db)
        plt.xlabel("Dataset scale")
        plt.ylabel("p95 latency (ms)")
        plt.title(f"Query p95 Latency vs Scale: {op}")
        plt.legend()
        savefig(plots_dir / f"{op}_p95_latency.png")

    # Plots per query: throughput vs scale
    for op in query_ops:
        q = summ[summ["op"] == op].copy()
        if q.empty:
            continue
        for db in q["db"].unique():
            sub = q[q["db"] == db].sort_values("scale_rank")
            plt.plot(sub["scale"], sub["throughput_ops_s"], marker="o", label=db)
        plt.xlabel("Dataset scale")
        plt.ylabel("Throughput (ops/sec)")
        plt.title(f"Query Throughput vs Scale: {op}")
        plt.legend()
        savefig(plots_dir / f"{op}_throughput.png")

    print(f"Plots in: {plots_dir}")


if __name__ == "__main__":
    main()
