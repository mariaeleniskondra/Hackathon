# Mock source platforms API

The assignment allows sources that are "documented mock APIs / datasets". Besides reading the
JSON/CSV exports, the connectors can read the two demo platforms through a small REST API
(`mock_sources/server.py`, Python standard library only). The API serves the same records as
`datasets/platform_a.json` and `datasets/platform_b.csv`, so a sync from the API gives exactly
the same database as a sync from the files (checked by `tests/test_sync_from_api_db.py`).

## Endpoints

| Method and path | Returns |
| --- | --- |
| `GET /` | list of endpoints |
| `GET /health` | `{"status": "ok"}` |
| `GET /platform-a/companies` | Platform A records, with Platform A's field names (`company_id`, `company_name`, ...) |
| `GET /platform-b/freelancers` | Platform B rows, with the CSV column names (`freelancer_id`, `full_name`, ...) |

Query parameters of the two data endpoints:

| Parameter | Meaning |
| --- | --- |
| `page` | 1, 2, ... (default 1) |
| `limit` | 1 to 500 (default 100) |
| `updated_since` | ISO 8601 time. Only records changed at or after it. Records whose date is missing or unreadable are always returned, so the connector rejects them exactly as it does for a file. |

Answer:

```json
{"source": "Platform A", "page": 1, "limit": 100, "total": 500, "next_page": 2, "results": [ {...} ]}
```

`next_page` is `null` on the last page. Errors: `400` bad parameter, `404` unknown path, `405` any method other
than GET, `429` simulated rate limit (see below). The API is read-only.

## Using it

Without Docker:

```
python3 -m mock_sources.server --port 4000
curl "http://localhost:4000/platform-a/companies?limit=2"

export PLATFORM_A_API_URL=http://localhost:4000/platform-a/companies
export PLATFORM_B_API_URL=http://localhost:4000/platform-b/freelancers
python3 connectors/sync.py --source platform_a --mode full
python3 connectors/sync.py --source platform_b --mode full
```

With Docker Compose the API runs as the `mock-sources` service (port 4000 on localhost). Put these two
lines in `.env.docker` to make the backend read the sources through it, then restart:

```
PLATFORM_A_API_URL=http://mock-sources:4000/platform-a/companies
PLATFORM_B_API_URL=http://mock-sources:4000/platform-b/freelancers
```

The Sync page and `POST /api/sync/:source` then use the API. With the variables empty (the default) the
connectors read the dataset files as before.

Where a source is read from, in order: `--file`, then the source's `PLATFORM_*_API_URL`, then the default file.
`connector_a.py` and `connector_b.py` also accept `--url` and `--updated-since` when run on their own.

## What the connector client does (`connectors/http_source.py`)

- Reads all pages and hands every record unchanged to the connector's `prepare_record`.
- Accepts only `http://` and `https://` URLs.
- Timeouts, network errors, HTTP 429 and 5xx are retried 3 times with exponential backoff
  (a `Retry-After` header is respected, up to 30 s). Other HTTP errors, invalid JSON, an unexpected
  response shape or paging that does not advance fail the sync at once with a clear error in `sync_logs`.
- Error messages never include the query string.

## Demo: retries

`MOCK_FAIL_EVERY=3 python3 -m mock_sources.server` (or `MOCK_FAIL_EVERY=3` in `.env.docker`) answers every
3rd request with HTTP 429. The sync still finishes, a few seconds slower.

## Limits

- The API serves the synthetic demo data. It does not replace a real platform.
- No authentication. A real source would need an API key sent in a header, kept in `.env`.
- `updated_since` is available but a sync does not send it by itself: the incremental sync still compares
  content hashes, which keeps its results identical to the file-based one.
