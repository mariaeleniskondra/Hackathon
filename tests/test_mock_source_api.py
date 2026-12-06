"""Source REST API: the mock platforms server, the HTTP client and the choice
between file and API. No database needed."""
import json
import threading
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, HTTPServer

import pytest

from connectors import connector_a, connector_b
from connectors.http_source import SourceAPIError, fetch_records
from connectors.sync import SOURCES, resolve_input
from mock_sources.server import MockSourceServer, parse_time


def _serve(server):
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    return thread


@pytest.fixture(scope="module")
def mock_url():
    server = MockSourceServer(("127.0.0.1", 0))
    _serve(server)
    yield f"http://127.0.0.1:{server.server_address[1]}"
    server.shutdown()
    server.server_close()


def _get(url):
    try:
        with urllib.request.urlopen(url, timeout=5) as response:
            return response.status, json.loads(response.read())
    except urllib.error.HTTPError as exc:
        return exc.code, json.loads(exc.read())


class _FixedHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        body = self.server.body.encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args):
        pass


@pytest.fixture
def fixed_server():
    """A server that always answers with whatever text the test sets in .body."""
    server = HTTPServer(("127.0.0.1", 0), _FixedHandler)
    server.body = ""
    _serve(server)
    yield server, f"http://127.0.0.1:{server.server_address[1]}/data"
    server.shutdown()
    server.server_close()


# --- the API gives the same records as the files ---------------------------

@pytest.mark.parametrize("page_size", [100, 37, 500])
def test_platform_a_api_equals_file(mock_url, page_size):
    from_api = fetch_records(f"{mock_url}/platform-a/companies", page_size=page_size)
    assert from_api == connector_a.load_records(connector_a.DEFAULT_FILE)
    assert len(from_api) == 500


def test_platform_b_api_equals_file(mock_url):
    from_api = fetch_records(f"{mock_url}/platform-b/freelancers")
    assert from_api == connector_b.load_records(connector_b.DEFAULT_FILE)
    assert len(from_api) == 500


def test_api_records_map_exactly_like_file_records(mock_url):
    api = fetch_records(f"{mock_url}/platform-a/companies")
    from_file = connector_a.load_records(connector_a.DEFAULT_FILE)
    for raw_api, raw_file in zip(api[:50], from_file[:50]):
        assert connector_a.prepare_record(raw_api) == connector_a.prepare_record(raw_file)


# --- updated_since ----------------------------------------------------------

def test_updated_since_returns_only_newer_or_unreadable(mock_url):
    since = "2026-11-15T00:00:00Z"
    everything = connector_a.load_records(connector_a.DEFAULT_FILE)
    cutoff = parse_time(since)
    expected = [r for r in everything
                if (t := parse_time(r.get("last_modified"))) is None or t >= cutoff]

    got = fetch_records(f"{mock_url}/platform-a/companies", since=since)
    assert got == expected
    assert 0 < len(got) < len(everything)


def test_updated_since_in_the_future_leaves_only_unreadable_dates(mock_url):
    got = fetch_records(f"{mock_url}/platform-b/freelancers", since="2999-01-01T00:00:00Z")
    assert all(parse_time(r["updated_at"]) is None for r in got)


# --- server answers ---------------------------------------------------------

def test_server_envelope_and_paging(mock_url):
    status, body = _get(f"{mock_url}/platform-a/companies?page=5&limit=100")
    assert status == 200
    assert (body["page"], body["limit"], body["total"]) == (5, 100, 500)
    assert body["next_page"] is None and len(body["results"]) == 100
    _, first = _get(f"{mock_url}/platform-a/companies?limit=100")
    assert first["next_page"] == 2


@pytest.mark.parametrize("query", ["limit=0", "limit=501", "page=0", "page=abc",
                                   "updated_since=yesterday"])
def test_server_rejects_bad_parameters(mock_url, query):
    status, body = _get(f"{mock_url}/platform-a/companies?{query}")
    assert status == 400 and "error" in body


def test_server_health_index_unknown_path_and_read_only(mock_url):
    assert _get(f"{mock_url}/health") == (200, {"status": "ok"})
    assert "/platform-a/companies" in _get(f"{mock_url}/")[1]["endpoints"]
    assert _get(f"{mock_url}/nope")[0] == 404
    request = urllib.request.Request(f"{mock_url}/platform-a/companies", method="POST", data=b"{}")
    with pytest.raises(urllib.error.HTTPError) as excinfo:
        urllib.request.urlopen(request, timeout=5)
    assert excinfo.value.code == 405


# --- client behaviour -------------------------------------------------------

def test_client_retries_rate_limit_and_still_gets_everything():
    server = MockSourceServer(("127.0.0.1", 0), fail_every=2)  # every 2nd request: 429
    _serve(server)
    waits = []
    try:
        url = f"http://127.0.0.1:{server.server_address[1]}/platform-a/companies"
        got = fetch_records(url, sleep=waits.append)
    finally:
        server.shutdown()
        server.server_close()
    assert len(got) == 500
    assert waits and set(waits) == {1.0}  # waited as long as Retry-After said


def test_client_gives_up_when_nothing_listens():
    waits = []
    with pytest.raises(SourceAPIError, match="after 3 attempts"):
        fetch_records("http://127.0.0.1:9/x", retries=2, backoff=0.1, sleep=waits.append)
    assert waits == [0.1, 0.2]  # exponential backoff between attempts


def test_client_does_not_retry_client_errors(mock_url):
    waits = []
    with pytest.raises(SourceAPIError, match="HTTP 404"):
        fetch_records(f"{mock_url}/missing", sleep=waits.append)
    assert waits == []


@pytest.mark.parametrize("body", ["not json", "[1, 2]", '{"foo": 1}', '{"results": "x"}'])
def test_client_rejects_unexpected_bodies(fixed_server, body):
    server, url = fixed_server
    server.body = body
    with pytest.raises(SourceAPIError):
        fetch_records(url)


def test_client_stops_a_server_that_never_ends_the_paging(fixed_server):
    server, url = fixed_server
    server.body = json.dumps({"results": [], "next_page": 1})
    with pytest.raises(SourceAPIError, match="invalid paging"):
        fetch_records(url)


@pytest.mark.parametrize("url", ["file:///etc/passwd", "ftp://example.com/x", "/tmp/x.json"])
def test_client_accepts_only_http_urls(url):
    with pytest.raises(ValueError, match="http"):
        fetch_records(url)


def test_error_messages_do_not_leak_the_query_string():
    with pytest.raises(SourceAPIError) as excinfo:
        fetch_records("http://127.0.0.1:9/x?token=secret", retries=0)
    assert "secret" not in str(excinfo.value)


# --- file or API ------------------------------------------------------------

def test_resolve_input_prefers_file_then_api_then_default():
    source = SOURCES["platform_a"]
    env = {"PLATFORM_A_API_URL": "http://mock:4000/platform-a/companies"}
    assert resolve_input(source, "x.json", env) == {"path": "x.json"}
    assert resolve_input(source, None, env) == {"url": env["PLATFORM_A_API_URL"]}
    assert resolve_input(source, None, {}) == {"path": source["default_file"]}
    assert resolve_input(source, None, {"PLATFORM_A_API_URL": "  "}) == {"path": source["default_file"]}


def test_every_source_has_its_own_url_variable():
    assert SOURCES["platform_a"]["url_env"] == "PLATFORM_A_API_URL"
    assert SOURCES["platform_b"]["url_env"] == "PLATFORM_B_API_URL"
