"""Generate Big Challenge plots from measured benchmark results."""

import csv
from collections import Counter
from pathlib import Path

import matplotlib

matplotlib.use("Agg")

import matplotlib.pyplot as plt
import numpy as np


ROOT = Path(__file__).resolve().parents[1]
INPUT = ROOT / "experiments" / "big_challenge"
OUTPUT = INPUT / "plots"

OUTPUT.mkdir(parents=True, exist_ok=True)

with (INPUT / "bc_exact_results.csv").open(
    encoding="utf-8", newline=""
) as file:
    rows = list(csv.DictReader(file))

with (INPUT / "bc_comparison.csv").open(
    encoding="utf-8", newline=""
) as file:
    summary = next(csv.DictReader(file))

assert len(rows) == int(summary["measurement_count"])

plt.rcParams.update({
    "font.size": 11,
    "axes.spines.top": False,
    "axes.spines.right": False,
    "figure.facecolor": "white",
})


def save(fig, filename):
    path = OUTPUT / filename
    fig.savefig(path, dpi=220, bbox_inches="tight")
    plt.close(fig)
    print("SAVED:", path)


# 1. Mean, median and p95 latency
fig, ax = plt.subplots(figsize=(9, 5))

metrics = ["mean", "median", "p95"]

exact = [
    float(summary[f"exact_{metric}_ms"]) / 1000
    for metric in metrics
]

lsh = [
    float(summary[f"lsh_{metric}_ms"]) / 1000
    for metric in metrics
]

x = np.arange(len(metrics))

bars1 = ax.bar(
    x - 0.18, exact, 0.36,
    label="Exact", color="#64748b"
)

bars2 = ax.bar(
    x + 0.18, lsh, 0.36,
    label="LSH", color="#16877c"
)

ax.bar_label(bars1, fmt="%.3f", padding=4)
ax.bar_label(bars2, fmt="%.3f", padding=4)

ax.set_xticks(x, ["Mean", "Median", "p95"])
ax.set_ylabel("Latency (seconds)")
ax.set_ylim(0, max(exact + lsh) * 1.25)
ax.set_title("Exact vs LSH search latency", fontweight="bold")
ax.legend()
ax.grid(axis="y", alpha=0.2)
ax.set_axisbelow(True)

save(fig, "latency_comparison.png")


# 2. Recall distribution
recalls = [
    float(row["recall_at_k"])
    for row in rows
    if row["recall_at_k"] != ""
]

counts = Counter(recalls)
values = sorted(counts)

fig, ax = plt.subplots(figsize=(8, 5))

bars = ax.bar(
    [f"{value:.0%}" for value in values],
    [counts[value] for value in values],
    color="#16877c",
    width=0.5,
)

ax.bar_label(bars, padding=5)
ax.set_ylim(0, max(counts.values()) * 1.25)
ax.set_xlabel("Recall@K")
ax.set_ylabel("Number of measurements")
ax.set_title(
    f"Recall@{summary['k']} distribution\n"
    f"Mean recall: {float(summary['mean_recall']):.1%}",
    fontweight="bold",
)
ax.grid(axis="y", alpha=0.2)
ax.set_axisbelow(True)

save(fig, "recall_distribution.png")


# 3. Individual search latencies
fig, ax = plt.subplots(figsize=(10, 5))

positions = range(1, len(rows) + 1)

ax.plot(
    positions,
    [float(row["exact_latency_ms"]) / 1000 for row in rows],
    label="Exact",
    color="#64748b",
)

ax.plot(
    positions,
    [float(row["lsh_latency_ms"]) / 1000 for row in rows],
    label="LSH",
    color="#16877c",
)

ax.set_xlabel("Measurement number")
ax.set_ylabel("Latency (seconds)")
ax.set_title("Search latency across measurements", fontweight="bold")
ax.legend()
ax.grid(alpha=0.2)

save(fig, "latency_per_measurement.png")

print("ALL BIG CHALLENGE PLOTS GENERATED")
