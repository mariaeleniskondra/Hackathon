"""Generate clustering evaluation plots from experiment CSV files.

Usage:
    python spark/plot_clustering.py

Dependency:
    pip install matplotlib
"""

import argparse
import csv
from pathlib import Path

import matplotlib

matplotlib.use("Agg")

import matplotlib.pyplot as plt


ROOT_DIR = Path(__file__).resolve().parents[1]
DEFAULT_INPUT = ROOT_DIR / "experiments" / "clustering_v2"


def read_csv(path):
    with path.open(encoding="utf-8", newline="") as file:
        return list(csv.DictReader(file))


def generate_plots(input_dir):
    metrics = read_csv(input_dir / "clustering_metrics.csv")
    summary = read_csv(input_dir / "clustering_summary.csv")

    metrics = sorted(
        [row for row in metrics if row["status"] == "evaluated"],
        key=lambda row: int(row["k"]),
    )

    selected = next(
        row for row in metrics
        if row["selected"].lower() == "true"
    )

    summary = sorted(
        summary,
        key=lambda row: int(row["cluster_id"]),
    )

    output_dir = input_dir / "plots"
    output_dir.mkdir(parents=True, exist_ok=True)

    ks = [int(row["k"]) for row in metrics]
    scores = [float(row["silhouette_score"]) for row in metrics]
    costs = [float(row["training_cost"]) for row in metrics]

    best_k = int(selected["k"])
    revision = selected["data_revision"]
    total = int(selected["assigned_profiles"])
    seed = selected["seed"]

    labels = [row["cluster_label"] for row in summary]
    sizes = [int(row["cluster_size"]) for row in summary]

    assert sum(sizes) == total
    assert len(summary) == best_k

    plt.rcParams.update({
        "font.size": 11,
        "axes.spines.top": False,
        "axes.spines.right": False,
        "figure.facecolor": "white",
        "axes.facecolor": "white",
    })

    def save(fig, filename):
        path = output_dir / filename
        fig.savefig(path, dpi=220, bbox_inches="tight")
        plt.close(fig)
        print(f"SAVED: {path}")

    # 1. Silhouette score
    fig, ax = plt.subplots(figsize=(8, 5))

    colors = [
        "#16877C" if k == best_k else "#A9BBCD"
        for k in ks
    ]

    bars = ax.bar(
        [str(k) for k in ks],
        scores,
        color=colors,
        width=0.55,
    )

    ax.bar_label(
        bars,
        labels=[f"{score:.4f}" for score in scores],
        padding=6,
    )

    ax.set_ylim(min(0, min(scores) - 0.05), max(scores) * 1.25)
    ax.set_xlabel("Number of clusters (K)")
    ax.set_ylabel("Silhouette score")
    ax.set_title(
        "K-Means model selection\n"
        f"{total} profiles | Revision {revision} | Seed {seed}",
        loc="left",
        fontweight="bold",
        pad=18,
    )
    ax.grid(axis="y", alpha=0.2)
    ax.set_axisbelow(True)

    save(fig, "silhouette_by_k.png")

    # 2. Training cost
    fig, ax = plt.subplots(figsize=(8, 5))

    ax.plot(
        ks,
        costs,
        marker="o",
        markersize=8,
        linewidth=2.5,
        color="#315F91",
    )

    for k, cost in zip(ks, costs):
        ax.annotate(
            f"{cost:.2f}",
            (k, cost),
            xytext=(0, 12),
            textcoords="offset points",
            ha="center",
        )

    ax.set_xticks(ks)
    ax.set_ylim(0, max(costs) * 1.2)
    ax.set_xlabel("Number of clusters (K)")
    ax.set_ylabel("Training cost (WCSS)")
    ax.set_title(
        "K-Means training cost\n"
        f"{total} profiles | Revision {revision}",
        loc="left",
        fontweight="bold",
        pad=18,
    )
    ax.grid(axis="y", alpha=0.2)

    save(fig, "training_cost_by_k.png")

    # 3. Cluster distribution
    fig, ax = plt.subplots(figsize=(9, 5))

    bars = ax.barh(
        labels,
        sizes,
        color="#315F91",
        height=0.58,
    )

    ax.bar_label(
        bars,
        labels=[
            f"{size} ({size / total:.1%})"
            for size in sizes
        ],
        padding=7,
    )

    ax.invert_yaxis()
    ax.set_xlim(0, max(sizes) * 1.35)
    ax.set_xlabel("Number of profiles")
    ax.set_title(
        "Business cluster distribution\n"
        f"K = {best_k} | {total} assigned profiles",
        loc="left",
        fontweight="bold",
        pad=18,
    )
    ax.grid(axis="x", alpha=0.2)
    ax.set_axisbelow(True)

    save(fig, "cluster_distribution.png")

    print(f"Selected K: {best_k}")
    print(f"Total assigned profiles: {total}")
    print("All three plots generated successfully.")


def main():
    parser = argparse.ArgumentParser(
        description="Generate clustering evaluation plots."
    )
    parser.add_argument(
        "--input-dir",
        type=Path,
        default=DEFAULT_INPUT,
    )
    args = parser.parse_args()
    generate_plots(args.input_dir)


if __name__ == "__main__":
    main()
