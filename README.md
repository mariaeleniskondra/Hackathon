# Smart Helix – Professional Profiles Platform

Smart Helix Spark 2026 Hackathon – Project 2.

## 1. Project Overview

Smart Helix is a platform for collecting, integrating,
searching and analyzing professional business profiles.

The platform supports SMEs, Young Entrepreneurs and
Freelancers from two simulated external data sources.

Main functionalities:

- Data integration from JSON and CSV sources.
- Data normalization and taxonomy mapping.
- Full and incremental synchronization.
- Duplicate prevention and rejected-record logging.
- Profile search, filtering and pagination.
- REST API with CRUD operations.
- Similar profile recommendations.
- Potential business partner recommendations.
- Business profile clustering.
- Automatic ML recomputation.
- Large-scale similarity search using LSH.

## 2. System Architecture

```text
Platform A (JSON)     Platform B (CSV)
         |                    |
         +---------+----------+
                   |
          Python Connectors
                   |
       Normalization and Sync
                   |
                 MySQL
                   |
        Versioned Data Export
                   |
            ML Orchestrator
                   |
     +-------------+-------------+
     |             |             |
 Similarity    Matchmaking    Clustering
     |             |             |
     +-------------+-------------+
                   |
                 MySQL
                   |
            Express REST API
                   |
             React Frontend
```

### Technology Stack

| Component | Technology |
|---|---|
| Frontend | React, Vite |
| Backend | Node.js, Express |
| Database | MySQL 8 |
| Data Integration | Python |
| Machine Learning | Apache Spark, PySpark |
| Similarity | TF-IDF, Cosine Similarity |
| Matchmaking | Complementary needs and skills |
| Clustering | K-Means |
| Large-scale Search | LSH |
| Deployment | Docker Compose, Makefile |
| Version Control | Git, GitHub |

## 3. Repository Structure

| Directory | Description |
|---|---|
| database/ | Database schemas and initialization |
| datasets/ | Mock datasets, taxonomy and generators |
| connectors/ | Data integration, synchronization and ML orchestration |
| spark/ | ML pipelines and scalability experiments |
| backend/ | Express REST API and backend tests |
| frontend/ | React web application |
| tests/ | Python unit and integration tests |
| docs/ | Benchmarks and technical documentation |

## 4. Installation and Execution

### Prerequisites

- Git
- Docker Engine or Docker Desktop
- Docker Compose v2
- GNU Make
- Internet connection for the initial image build

On Windows, WSL2 with Docker Desktop integration
is recommended.

Python, Java, Node.js and MySQL are installed
inside the Docker containers. Separate host
installations are not required for normal operation.

### Clone the repository

```bash
git clone https://github.com/mariaeleniskondra/Hackathon.git
cd Hackathon
git checkout develop
```

### Start the application

From the repository root:

```bash
make up
```

The Makefile automatically generates the Docker
environment credentials if they do not exist.

Docker builds and starts the following services:

- MySQL database
- Express backend with Python and Spark
- React frontend

The database schema is initialized automatically
when a new MySQL volume is created.

### Access the application

Frontend:

http://localhost:5174

Backend:

http://localhost:5001

API health check:

http://localhost:5001/api/health

### Stop the application

```bash
make down
```

Database contents are preserved in a named Docker
volume. Do not use `docker compose down -v`
unless permanent deletion of the database is intended.

### Additional commands

```bash
make ps
make logs
make build
make restart
make config
```

## 5. Data Synchronization

The first startup creates the database schema.
Business profiles must then be imported.

Open the Data Sync page and select Full Sync
for both external platforms.

Alternatively, use the REST API:

```bash
curl -X POST http://localhost:5001/api/sync/platform_a \
  -H "Content-Type: application/json" \
  -d '{"mode":"full"}'

curl -X POST http://localhost:5001/api/sync/platform_b \
  -H "Content-Type: application/json" \
  -d '{"mode":"full"}'
```

For incremental synchronization, use:

```json
{"mode":"incremental"}
```

### Expected Dataset Results

| Source | Input records | Accepted | Rejected |
|---|---:|---:|---:|
| Platform A | 500 | 478 | 22 |
| Platform B | 500 | 471 | 29 |
| Total | 1000 | 949 | 51 |

The datasets intentionally contain invalid records
to demonstrate validation and rejection handling.

A partial synchronization status is expected when
invalid records are rejected but valid records
are successfully imported.

Repeated synchronization of unchanged records
does not create duplicate profiles.

## 6. Machine Learning

### Run all ML pipelines

After importing the data, execute:

```bash
docker compose --env-file .env.docker \
  exec -T -w /app backend python3 connectors/run_ml.py
```

The orchestrator creates a shared versioned snapshot
and executes the required ML pipelines.

Results are stored in MySQL and served through
the REST API. ML computation is not performed
for every user search.

### Similarity

Business profile features are extracted from
descriptions, categories, skills, services
and products.

The pipeline applies:

- Text preprocessing
- Tokenization
- TF-IDF feature extraction
- L2 normalization
- Cosine Similarity
- Top-5 recommendation ranking

### Matchmaking

The matchmaking algorithm recommends potential
business partners based on complementary
needs, skills and services.

The score also considers category compatibility
and matching locations.

Each recommendation includes its score,
matched skills and an explanation.

### Clustering

The clustering pipeline uses K-Means to group
professional profiles based on TF-IDF features.

The candidate values K=3, K=5 and K=8
are evaluated using the Silhouette Score.

| K | Silhouette Score |
|---:|---:|
| 3 | 0.205825 |
| 5 | 0.313195 |
| 8 | 0.262628 |

The selected model is K=5.

| Cluster | Profiles |
|---|---:|
| Design | 182 |
| Technology | 179 |
| Data & Analytics | 196 |
| Business Services | 189 |
| Marketing | 203 |
| Total | 949 |

### ML Results

| Metric | Result |
|---|---:|
| Input profiles | 949 |
| Similarity recommendations | 4745 |
| Matchmaking recommendations | 4745 |
| Cluster assignments | 949 |
| Clustering coverage | 100% |

### Automatic ML Recomputation

Automatic ML execution can be enabled with:

```bash
ML_AUTO_RUN=1 make up
```

When enabled, successful profile changes and
completed successful or partial synchronization
operations can trigger ML recomputation.

The default configuration is ML_AUTO_RUN=0,
allowing explicit execution of the orchestrator.

Data and computed revisions are used to detect
outdated results.

The common computed revision advances when all
required pipelines have published results for
the corresponding data revision.

## 7. Big Challenge – Large-scale Similarity Search

The scalability experiment compares exact
nearest-neighbor search with Locality Sensitive
Hashing using synthetic normalized vectors.

The largest experiment uses:

- 1,100,000 vectors
- 128 dimensions
- 20 evaluation queries
- Top-K = 10
- 12 hash tables
- Bucket length = 0.02

### Benchmark Results

| Vectors | Recall@10 | Exact time/query | LSH time/query | Speedup |
|---:|---:|---:|---:|---:|
| 100,000 | 91% | 2.384 s | 0.455 s | 5.25x |
| 100,000 | 100% | 2.277 s | 0.437 s | 5.21x |
| 1,100,000 | 100% | 8.947 s | 0.533 s | 16.78x |

The first experiment uses six hash tables.
The remaining experiments use twelve.

Recall is measured against exact search results
for the sampled evaluation queries.

The reported times are average query times.
Index construction is measured separately.

The results depend on the dataset, hardware,
implementation and LSH configuration.

The main application uses exact Cosine Similarity
for its current business-profile dataset.
LSH is evaluated separately for scalability.

See [scaling benchmark documentation](docs/benchmarks/scaling_k10/README.md)
for detailed parameters, logs and plots.

## 8. REST API

| Method | Endpoint | Description |
|---|---|---|
| GET | /api/health | Application and database health |
| GET | /api/profiles | Search and list profiles |
| GET | /api/profiles/:id | Profile details |
| POST | /api/profiles | Create a manual profile |
| PUT | /api/profiles/:id | Update a profile |
| DELETE | /api/profiles/:id | Delete a profile |
| GET | /api/filters | Available filter values |
| GET | /api/profiles/:id/similar | Similar profiles |
| GET | /api/profiles/:id/partners | Potential partners |
| GET | /api/profiles/:id/cluster | Cluster information |
| GET | /api/sources | Source information |
| POST | /api/sync/:source | Execute synchronization |
| GET | /api/sync/logs | Synchronization history |

### Search Parameters

The profiles endpoint supports:

- search
- type
- category
- location
- skill
- source
- page
- limit (maximum 100)

Example:

```bash
curl "http://localhost:5001/api/profiles?search=Cosmos&page=1&limit=12"
```

Multiple filters are combined using AND logic.
Filter dropdown counts represent global totals.

### Example Profile Request Body

```json
{
  "name": "Example Studio",
  "type": "Freelancer",
  "description": "Professional software services.",
  "category": "Technology",
  "location": "Patras",
  "profile_url": "https://example.com/profile",
  "skills": ["Python", "SQL"],
  "services": ["Data Analysis"],
  "products": [],
  "needs": ["Digital Marketing"]
}
```

## 9. Database and Data Quality

The database contains 15 tables, including:

- Business profiles and data sources.
- Normalized terms and profile relationships.
- Synchronization logs.
- Similarity recommendations.
- Matchmaking recommendations.
- Cluster assignments.
- ML revision tracking.

The SQL initialization files are executed
in a consistent order.

Normalization, content-based duplicate detection,
source information and revision tracking help
maintain data integrity.

ML results are published using database transactions
and revision checks.

## 10. Testing and Validation

Final validation performed on 6 December 2026:

| Test category | Passed | Failed |
|---|---:|---:|
| Python unit and integration tests | 391 | 0 |
| Database initialization tests | 10 | 0 |
| Backend tests | 99 | 0 |
| Total | 500 | 0 |

Additional validation:

- Frontend ESLint: passed.
- Frontend production build: passed.
- Fresh Docker database installation: passed.
- Full and incremental synchronization: passed.
- All three ML pipelines: passed.
- REST API integration: passed.
- Real database CRUD operations: passed.
- Automatic ML execution: passed.
- Stale-result detection: passed.
- Database persistence after make down/up: passed.

The clean database installation was tested
using an independent Docker project and volume,
with existing Docker build caches.

### Run Tests Locally

Local development tests require Python,
Java 17, Node.js and the project dependencies.

Install the Python dependencies:

```bash
pip install -r spark/requirements.txt
```

Configure MySQL credentials using the environment
examples. Database integration tests require
permissions on the dedicated disposable databases:

- smart_helix_test
- smart_helix_init_test

Never configure destructive database tests
to use a production database.

Run Python tests:

```bash
ML_AUTO_RUN=0 DB_NAME=smart_helix_test \
python -m pytest
```

Run backend tests:

```bash
cd backend
npm ci
npm test
cd ..
```

Run frontend checks:

```bash
cd frontend
npm ci
npm run lint
npm run build
cd ..
```

## 11. Demonstration

1. Start the application with make up.
2. Open http://localhost:5174.
3. Display the integrated business profiles.
4. Demonstrate search, filters and pagination.
5. Search for Cosmos Labs.
6. Open its profile details.
7. Display Similar Profiles.
8. Display Potential Partners and explanations.
9. Display its assigned business cluster.
10. Open the Data Sync page.
11. Demonstrate incremental synchronization.
12. Present the Big Challenge benchmark results.

For the live demonstration, data import and ML
computation can be completed in advance.

## 12. Security and Limitations

The supplied datasets are simulated and do not
represent real personal or business records.

Environment credentials are excluded from Git.

The application is intended as a local hackathon
prototype, not a publicly deployed production service.

The Docker web services bind to localhost.

Similarity and matchmaking quality depend on
the quality of the available profile information.

The measured LSH recall is specific to the
evaluated queries and is not a universal guarantee.

The clustering silhouette indicates moderate
separation between the generated groups.

## 13. Team

| Member | Main Responsibilities |
|---|---|
| Milena | Spark environment, feature extraction, similarity pipeline, similarity integration, LSH scalability experiments and final integration testing |
| Niki | Matchmaking, scoring, clustering and ML evaluation |
| Marifylli | Database, taxonomy, Connector A, synchronization and ML orchestration |
| Ioanna | Connector B, REST API, CRUD, search, filters, React frontend and documentation |

All team members contributed to integration,
testing, documentation and presentation.
