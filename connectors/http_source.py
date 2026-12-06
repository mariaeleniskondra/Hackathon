"""Read a source's records from its REST API instead of a file.

The API must answer GET requests with paginated JSON:

  {"results": [ {...record...}, ... ], "page": 1, "next_page": 2}

`next_page` is null on the last page. Every record is handed unchanged to the
connector's prepare_record(), exactly like a record read from the JSON/CSV
export, so a file and an API give the same import result.

Only http(s) URLs are accepted. Timeouts, HTTP 429 and 5xx answers and
network errors are retried with exponential backoff. Any other HTTP error,
an invalid JSON body or an unexpected response shape raises SourceAPIError
at once (retrying would not help).
"""
import json
import time
import urllib.error
import urllib.parse
import urllib.request

DEFAULT_PAGE_SIZE = 100
MAX_PAGES = 10_000          # guard against a server that never ends the paging
MAX_RETRY_AFTER = 30.0      # seconds; longer Retry-After values are capped


class SourceAPIError(RuntimeError):
    """The source API could not be read."""


def _safe_url(url):
    """URL without query string, for error messages and logs."""
    parts = urllib.parse.urlsplit(url)
    return urllib.parse.urlunsplit((parts.scheme, parts.netloc, parts.path, "", ""))


def _page_url(url, page, page_size, since):
    parts = urllib.parse.urlsplit(url)
    query = dict(urllib.parse.parse_qsl(parts.query))
    query.update({"page": page, "limit": page_size})
    if since:
        query["updated_since"] = since
    return urllib.parse.urlunsplit(parts._replace(query=urllib.parse.urlencode(query)))


def _retry_delay(error, attempt, backoff):
    header = error.headers.get("Retry-After") if isinstance(error, urllib.error.HTTPError) else None
    try:
        if header is not None:
            return min(max(float(header), 0.0), MAX_RETRY_AFTER)
    except ValueError:
        pass
    return backoff * (2 ** attempt)


def _get_json(url, timeout, retries, backoff, sleep, headers):
    last_problem = "no attempt made"
    for attempt in range(retries + 1):
        request = urllib.request.Request(
            url, headers={"Accept": "application/json", **(headers or {})})
        try:
            with urllib.request.urlopen(request, timeout=timeout) as response:  # noqa: S310 (http/https only, checked by the caller)
                body = response.read()
        except urllib.error.HTTPError as exc:
            if exc.code != 429 and exc.code < 500:
                raise SourceAPIError(f"HTTP {exc.code} from {_safe_url(url)}") from exc
            last_problem = f"HTTP {exc.code}"
            delay = _retry_delay(exc, attempt, backoff)
        except (urllib.error.URLError, TimeoutError, ConnectionError, OSError) as exc:
            last_problem = f"{type(exc).__name__}: {getattr(exc, 'reason', exc)}"
            delay = _retry_delay(exc, attempt, backoff)
        else:
            try:
                return json.loads(body.decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                raise SourceAPIError(f"invalid JSON from {_safe_url(url)}") from exc
        if attempt < retries:
            sleep(delay)
    raise SourceAPIError(
        f"{_safe_url(url)} unavailable after {retries + 1} attempts ({last_problem})")


def fetch_records(url, since=None, page_size=DEFAULT_PAGE_SIZE, timeout=10,
                  retries=3, backoff=0.5, sleep=time.sleep, headers=None):
    """All records of the source, page by page, as a list of dicts.

    `since` (ISO 8601 text) is sent as `updated_since`: the API then returns
    only records changed at or after that time."""
    if urllib.parse.urlsplit(url).scheme not in ("http", "https"):
        raise ValueError("source API url must start with http:// or https://")
    records, page = [], 1
    while True:
        payload = _get_json(_page_url(url, page, page_size, since),
                            timeout, retries, backoff, sleep, headers)
        results = payload.get("results") if isinstance(payload, dict) else None
        if not isinstance(results, list):
            raise SourceAPIError(
                f"unexpected response from {_safe_url(url)}: expected {{\"results\": [...]}}")
        records.extend(results)
        next_page = payload.get("next_page")
        if not next_page:
            return records
        if (not isinstance(next_page, int) or next_page <= page
                or page >= MAX_PAGES):
            raise SourceAPIError(
                f"invalid paging from {_safe_url(url)} (next_page={next_page!r})")
        page = next_page
