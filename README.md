# Smart-Helix – Professional Profiles Platform

Smart-Helix Spark 2026 Hackathon – Project 2.

The platform collects professional profiles (SMEs, Young Entrepreneurs, Freelancers) from two external sources, normalizes them into one common format, stores them in MySQL and lets users search, filter and manage them through a React web app. A PySpark pipeline finds similar profiles with LSH.

## Architecture

```
datasets/ (Platform A JSON, Platform B CSV)
      │
connectors/ (Python: normalize + sync)  ──►  MySQL (smart_helix)
                                                │
                     ┌──────────────────────────┼─────────────────────┐
                     ▼                          ▼                     ▼
         backend/ (Express REST API)   connectors/export_for_spark.py  │
                     │                          ▼                     │
         frontend/ (React + Vite)      spark/ (PySpark similarity) ───┘
```

| Folder | Contents |
|--------|----------|
| `database/` | `schema.sql` (tables), `seed.sql` (sample data) |
| `datasets/` | `platform_a.json`, `platform_b.csv`, `taxonomy.json`, data generators |
| `connectors/` | Connector A, Connector B, `sync.py`, `export_for_spark.py` |
| `backend/` | Express API (`server.js`, routes, tests) |
| `frontend/` | React app (Vite) |
| `spark/` | PySpark similarity pipeline, LSH, benchmarks |
| `tests/` | Python tests (pytest) |
| `docs/` | Benchmarks and expected results |

## Prerequisites

| Tool | Version |
|------|---------|
| Node.js | 20 LTS or newer |
| Python | 3.10 – 3.12 (not 3.13) |
| MySQL | 8.x |
| Java | 17 (only for Spark) |
| Git | any recent version |

## Installation

All commands are for PowerShell and run from the repository root unless noted.

### 1. Clone the repository

```powershell
git clone https://github.com/mariaeleniskondra/Hackathon.git
cd Hackathon
git checkout develop
```

### 2. Environment variables

```powershell
Copy-Item .env.example .env
Copy-Item backend\.env.example backend\.env
```

Edit both files and set your MySQL password in `DB_PASSWORD`.
The root `.env` is used by the Python connectors, `backend/.env` by the Express API.

### 3. Database

```powershell
Get-Content database\schema.sql, database\seed.sql | mysql -u root -p
```

This creates the `smart_helix` database with its tables and sample data.
(Alternative: open both files in MySQL Workbench and run them in this order.)

### 4. Python environment

```powershell
python -m venv .venv
.venv\Scripts\Activate.ps1
pip install -r spark\requirements.txt
```

If activation is blocked, run once:
`Set-ExecutionPolicy -Scope CurrentUser RemoteSigned`

### 5. Import data from the two platforms

```powershell
python connectors\sync.py --source platform_a --mode full
python connectors\sync.py --source platform_b --mode full
```

Invalid records are rejected and logged. Use `--mode incremental` to import only new or changed profiles.

### 6. Similarity pipeline (Spark)

```powershell
python connectors\export_for_spark.py
python spark\run_similarity_pipeline.py --input datasets\export\profiles.json --k 5
```

Options: `--input` (exported profiles), `--output` (results file), `--k` (similar profiles per profile).
Without arguments the pipeline runs on the test fixture `tests/fixtures/export_sample.json`.

### 7. Backend (Express API)

```powershell
cd backend
npm install
npm run dev
```

The API runs on http://localhost:5000. Check it with http://localhost:5000/api/health.

### 8. Frontend (React)

In a second terminal:

```powershell
cd frontend
npm install
npm run dev
```

Open http://localhost:5173. Requests to `/api` are forwarded to the backend.

## Tests

```powershell
python -m pytest          # Python: connectors, normalizer, sync, export
cd backend; node --test   # Backend API
```

## API

| Method | Endpoint | Description |
|--------|----------|-------------|
| GET | `/api/health` | Health check |
| GET | `/api/profiles` | List profiles. Filters: `search`, `type`, `category`, `location`, `skill`, `source`, `page`, `limit` (max 100) |
| GET | `/api/profiles/:id` | One profile |
| POST | `/api/profiles` | Create a profile (source `Manual`) |
| PUT | `/api/profiles/:id` | Update a profile |
| DELETE | `/api/profiles/:id` | Delete a profile |
| GET | `/api/filters` | Values for the filter dropdowns |
| GET | `/api/sources` | Data sources and last sync |
| POST | `/api/sync/:source` | Run a sync, body `{ "mode": "full" }` or `{ "mode": "incremental" }` |
| GET | `/api/sync/logs` | Sync history |

## Team

| Member | Responsibility |
|--------|----------------|
| Milena | data model, normalization , Spark similarity pipeline |
| Ioanna | Connector B, CRUD API, search & filters, React app, README |
| Marifylli |Connector A, Sources & sync API |
| Niki | Matchmaking |