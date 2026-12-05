# Big Challenge: Exact vs LSH Similarity Search

## Methodology

This experiment extends the existing Smart Helix Exact and LSH
benchmark implementation.

Both search methods use the same L2-normalized TF-IDF vectors
and the same eligible candidate profiles.

Exact search performs a full scan for each query.
LSH uses Bucketed Random Projection LSH.

Self-recommendations are excluded.

Recall@K is calculated as the number of common recommendations
divided by the number of exact Top-K recommendations.

Both methods are warmed up before measurement.
Execution order alternates to reduce ordering bias.

## Experimental configuration

- Data revision: 2
- Input profiles: 949
- Indexed profiles: 949
- Distinct queries: 30
- Top-K: 10
- Repetitions: 2
- Measurements per method: 60
- Query seed: 42
- LSH seed: 42
- Bucket length: 0.02
- Hash tables: 6
- Spark: 3.5.3
- Spark master: local[2]
- Python: 3.10.11
- Operating system: Windows

## Results

| Metric | Exact | LSH |
|---|---:|---:|
| Mean latency (ms) | 14073.83 | 359.66 |
| Median latency (ms) | 13828.55 | 332.29 |
| p95 latency (ms) | 15646.45 | 532.28 |
| Mean Recall@10 | 1.00 | 0.99 |

Measured mean latency speedup: 39.13x.

Minimum recall: 0.90.
Maximum recall: 1.00.

54 of 60 measurements achieved perfect recall.
The remaining six achieved recall of 0.90.

The same recall values were observed for each query
across both repetitions.

Feature extraction time: 7.409 seconds.
LSH index preparation time: 11.795 seconds.

## Visualizations

![Latency comparison](plots/latency_comparison.png)

![Recall distribution](plots/recall_distribution.png)

![Latency per measurement](plots/latency_per_measurement.png)

## Output files

- bc_exact_results.csv: per-query results, neighbor IDs,
  recall and latency measurements for both methods.
- bc_comparison.csv: aggregated benchmark statistics.

## Reproduction

Run from the repository root:

    python spark/evaluate_big_challenge.py --queries 30 --repeats 2 --k 10 --output-dir experiments/big_challenge

    python spark/plot_big_challenge.py

The exact dataset snapshot is required to reproduce
the reported neighbor results.

## Limitations

The measured speedup compares the existing Spark implementations,
not every possible optimized exact-search implementation.

The reported search latencies exclude feature extraction
and initial LSH index preparation.

Recall measures agreement with exact nearest neighbors,
not independent business relevance or classification accuracy.

The experiment uses 949 profiles on a local Spark environment.
The results do not establish million-profile scalability.

Two repetitions provide an initial latency comparison,
not an exhaustive performance characterization.

The dataset snapshot is local and is not committed to Git.
