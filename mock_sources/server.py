"""Mock source platforms: a documented REST API over the demo datasets.

Serves datasets/platform_a.json and datasets/platform_b.csv the way an external
platform would, so the connectors can be tested against a real HTTP API.
Standard library only.

  python3 -m mock_sources.server --port 4000

  GET /                                   list of endpoints
  GET /health                             {"status": "ok"}
  GET /platform-a/companies               Platform A records (JSON fields)
  GET /platform-b/freelancers             Platform B rows (CSV columns)

Query parameters of the two data endpoints:
  page            1, 2, ...   (default 1)
  limit           1 to 500    (default 100)
  updated_since   ISO 8601    only records changed at or after this time.
                  Records whose date is missing or unreadable are always
                  returned, so the connector can reject them as it does for a file.

Answer: {"source", "page", "limit", "total", "next_page", "results"}.
Errors: 400 for a bad parameter, 404 for an unknown path, 405 for other methods.

--fail-every N (or MOCK_FAIL_EVERY=N) answers every Nth data request with
HTTP 429 and Retry-After: 1, to show the connector's retry behaviour.
"""
import argparse
import csv
import json
import os
import threading
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

ROOT_DIR = Path(__file__).resolve().parents[1]
DATASETS_DIR = Path(os.environ.get("MOCK_DATASETS_DIR", ROOT_DIR / "datasets"))

MAX_LIMIT, DEFAULT_LIMIT = 500, 100

# path -> (source name, dataset file, field that holds the last-change date)
ENDPOINTS = {
    "/platform-a/companies": ("Platform A", "platform_a.json", "last_modified"),
    "/platform-b/freelancers": ("Platform B", "platform_b.csv", "updated_at"),
}


def load_dataset(path):
    path = Path(path)
    if path.suffix == ".csv":
        with path.open(newline="", encoding="utf-8-sig") as handle:
            return list(csv.DictReader(handle))
    return json.loads(path.read_text(encoding="utf-8"))


def parse_time(value):
    """ISO 8601 text -> aware UTC datetime, or None if it cannot be read."""
    if not isinstance(value, str):
        return None
    try:
        parsed = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
    except ValueError:
        return None
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)


def changed_since(records, date_field, since):
    return [r for r in records
            if (when := parse_time(r.get(date_field))) is None or when >= since]


class _BadRequest(ValueError):
    pass


def _int_param(params, name, default, low, high):
    if name not in params:
        return default
    try:
        value = int(params[name][0])
    except ValueError:
        raise _BadRequest(f"{name} must be an integer") from None
    if not low <= value <= high:
        raise _BadRequest(f"{name} must be between {low} and {high}")
    return value


class Handler(BaseHTTPRequestHandler):
    server_version = "MockSources/1.0"

    def _send(self, status, payload, extra_headers=None):
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        for key, value in (extra_headers or {}).items():
            self.send_header(key, value)
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        url = urlsplit(self.path)
        if url.path == "/":
            return self._send(200, {"endpoints": {
                path: {"source": name, "params": ["page", "limit", "updated_since"]}
                for path, (name, _, _) in ENDPOINTS.items()}})
        if url.path == "/health":
            return self._send(200, {"status": "ok"})
        endpoint = ENDPOINTS.get(url.path)
        if endpoint is None:
            return self._send(404, {"error": f"unknown path {url.path}"})

        if self.server.should_fail():
            return self._send(429, {"error": "rate limit (simulated)"},
                              {"Retry-After": "1"})
        name, _, date_field = endpoint
        params = parse_qs(url.query)
        try:
            page = _int_param(params, "page", 1, 1, 1_000_000)
            limit = _int_param(params, "limit", DEFAULT_LIMIT, 1, MAX_LIMIT)
            since = None
            if "updated_since" in params:
                since = parse_time(params["updated_since"][0])
                if since is None:
                    raise _BadRequest("updated_since must be an ISO 8601 date")
        except _BadRequest as exc:
            return self._send(400, {"error": str(exc)})

        records = self.server.datasets[url.path]
        if since is not None:
            records = changed_since(records, date_field, since)
        start = (page - 1) * limit
        chunk = records[start:start + limit]
        self._send(200, {
            "source": name, "page": page, "limit": limit, "total": len(records),
            "next_page": page + 1 if start + limit < len(records) else None,
            "results": chunk})

    def do_POST(self):
        self._send(405, {"error": "read-only API"}, {"Allow": "GET"})

    do_PUT = do_PATCH = do_DELETE = do_POST


class MockSourceServer(ThreadingHTTPServer):
    daemon_threads = True

    def __init__(self, address, datasets_dir=DATASETS_DIR, fail_every=0):
        super().__init__(address, Handler)
        self.datasets = {path: load_dataset(Path(datasets_dir) / filename)
                         for path, (_, filename, _) in ENDPOINTS.items()}
        self.fail_every = fail_every
        self._requests = 0
        self._lock = threading.Lock()

    def should_fail(self):
        if not self.fail_every:
            return False
        with self._lock:
            self._requests += 1
            return self._requests % self.fail_every == 0


def main():
    parser = argparse.ArgumentParser(description="Mock source platforms API.")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=4000)
    parser.add_argument("--fail-every", type=int,
                        default=int(os.environ.get("MOCK_FAIL_EVERY", "0") or 0),
                        help="answer every Nth data request with HTTP 429")
    args = parser.parse_args()
    server = MockSourceServer((args.host, args.port), fail_every=args.fail_every)
    print(f"Mock sources listening on http://{args.host}:{args.port}", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
