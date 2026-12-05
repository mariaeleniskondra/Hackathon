# Business Clustering Evaluation

## Methodology

Business profiles are represented using the shared L2-normalized
TF-IDF feature vectors. Spark ML K-Means groups profiles with
similar business characteristics.

Profiles with missing or zero feature vectors are excluded.
The model uses Euclidean distance and a fixed seed of 42.

Candidate values K = 3, 5 and 8 are evaluated using silhouette
score with squared Euclidean distance. The model with the
highest valid silhouette score is selected.

## Experimental dataset

- Data revision: 2
- Input profiles: 949
- Eligible profiles: 949
- Assigned profiles: 949
- Excluded profiles: 0
- Assignment coverage: 100%
- Random seed: 42

## Model selection

| K | Silhouette score | Training cost | Selected |
|---|---:|---:|---|
| 3 | 0.205825 | 738.804694 | No |
| 5 | 0.313195 | 635.489877 | Yes |
| 8 | 0.262628 | 596.455803 | No |

K = 5 achieved the highest silhouette score among the tested
configurations. Training cost decreased as K increased, but
K = 8 did not improve silhouette score.

![Silhouette score](plots/silhouette_by_k.png)

![Training cost](plots/training_cost_by_k.png)

## Cluster distribution

| Cluster ID | Label | Profiles | Share |
|---|---|---:|---:|
| 0 | Design | 182 | 19.18% |
| 1 | Technology | 179 | 18.86% |
| 2 | Data & Analytics | 196 | 20.65% |
| 3 | Business Services | 189 | 19.92% |
| 4 | Marketing | 203 | 21.39% |
| Total | | 949 | 100% |

![Cluster distribution](plots/cluster_distribution.png)

Cluster labels are derived from dominant business categories.
Representative terms are extracted from skills, services
and products using distinct profile frequencies.

## Reproducibility

A second evaluation using the same dataset, seed and environment
produced identical cluster assignments, cluster summaries,
representative terms and model evaluation scores.

Execution times and timestamps are excluded from equality checks.

Repeat results are stored in ../clustering_repeat/.

## Implementation and integration

- Spark ML K-Means clustering.
- Transactional MySQL persistence.
- Revision-aware cluster assignments.
- GET /api/profiles/:id/cluster.
- React ClusterBadge component.
- Shared ML orchestration.
- Local database initialization and Docker Compose schema integration.

## Validation

- Clustering algorithm: 46 tests passed.
- Clustering persistence: 75 tests passed.
- Clustering pipeline: 51 tests passed.
- Cluster REST API: 35 tests passed.
- Clustering orchestration: 12 tests passed.

Total: 219 clustering-specific tests passed across separate runs.

Additionally, all 10 database initialization tests passed
after integrating the clustering schema.

The complete clustering pipeline was executed successfully
against the local MySQL database and through the shared
ML orchestrator.

## Reproduction commands

Run from the repository root with the project Python environment.

    python database/init_db.py

    python spark/evaluate_clustering.py --input datasets/export/profiles_local.json --output-dir experiments/clustering_v2

    python -m pip install matplotlib==3.10.9

    python spark/plot_clustering.py

The local export is not committed to Git. Reproducing the exact
reported results requires the same revision-2 dataset.

To generate and publish clustering assignments from the current
database:

    python spark/run_clustering_pipeline.py

To refresh outdated ML results through the shared orchestrator:

    python connectors/run_ml.py

## Limitations

The selected K is optimal only within the tested candidate grid.

The observed weighted category purity of 100% is descriptive,
not independent classification accuracy, because category is
included in the feature representation.

The silhouette score indicates moderate cluster separation.

Cluster identifiers and sizes are specific to the computed
dataset snapshot and may change after recomputation.

Docker configuration was integrated and checked through database
initialization tests. Actual Docker image builds and container
execution remain unverified in the local Windows environment.

Existing Docker database volumes require application of the new
clustering schema without deleting stored data.
