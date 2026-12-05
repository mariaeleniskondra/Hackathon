# LSH Scaling Benchmark - Recall@10

## Objective

Evaluate Exact Search and Bucketed Random Projection LSH on structured synthetic datasets and examine the effect of the number of hash tables.

## Experimental setup

- Apache Spark 3.5.3
- Python 3.10
- WSL Ubuntu
- Host RAM: 24 GB
- Spark master: local[8]
- Spark driver memory: 8 GB
- Shuffle partitions: 32
- Vector dimensions: 128
- Synthetic clusters: 20
- Random seed: 42
- Bucket length: 0.02
- Top-K: 10

Synthetic vectors are generated around 20 cluster centers with added noise and L2 normalization.

Both methods use the same candidate vectors and query IDs within each experiment. Self-recommendations are excluded. Both methods are warmed up before measurement.

## Results

| Vectors | Queries | Hash tables | Recall@10 | Exact (s) | LSH (s) | Speedup |
|---:|---:|---:|---:|---:|---:|---:|
| 100000 | 10 | 6 | 91% | 2.384 | 0.455 | 5.246x |
| 100000 | 10 | 12 | 100% | 2.277 | 0.437 | 5.213x |
| 1100000 | 20 | 12 | 100% | 8.947 | 0.533 | 16.780x |

## Reproduction

Run from the repository root with the Python virtual environment activated.

    export SMARTHELIX_SPARK_MASTER='local[8]'
    export SMARTHELIX_SPARK_MEMORY=8g
    export SMARTHELIX_SPARK_PARTITIONS=32

Experiment A:

    python spark/benchmark_lsh_scaling.py --count 100000 --queries 10 --k 10 --num-hash-tables 6 --bucket-length 0.02

Experiment B:

    python spark/benchmark_lsh_scaling.py --count 100000 --queries 10 --k 10 --num-hash-tables 12 --bucket-length 0.02

Experiment C:

    python spark/benchmark_lsh_scaling.py --count 1100000 --queries 20 --k 10 --num-hash-tables 12 --bucket-length 0.02

## Visualizations

![Hash table comparison](hash_tables_recall.png)

![Response time comparison](scaling_response_time.png)

## Conclusion

Increasing the number of hash tables from 6 to 12 improved mean Recall@10 from 91% to 100% on the 100000-vector dataset.

On 1100000 vectors, LSH achieved 100% Recall@10 across the 20 tested queries and a mean search speedup of 16.78x.

## Limitations

- Results are based on structured synthetic data.
- Recall is measured against exact nearest neighbors.
- Perfect recall is not guaranteed for unseen queries.
- Search latency excludes dataset generation and index preparation.
- Exact Search uses a Python UDF.
- Each configuration was measured in one benchmark run.
- Execution times may vary depending on hardware and workload.

The raw benchmark logs and summary CSV are included in this directory.
