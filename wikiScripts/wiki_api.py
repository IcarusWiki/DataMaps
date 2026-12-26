"""Read pages of the ICARUS Wiki through its API."""

from __future__ import annotations

import http.cookiejar
import json
import time
import urllib.error
import urllib.parse
import urllib.request

API_URL = "https://icarus.wiki.gg/api.php"
USER_AGENT = "IcarusMapPublisher/1.0 (GitHub Actions; github.com/IcarusWiki/DataMaps)"
TIMEOUT_SECONDS = 120
SECONDS_BETWEEN_REQUESTS = 1.0
RATE_LIMIT_TRIES = 4


class WikiError(RuntimeError):
    pass


class WikiReader:
    def __init__(self, api_url: str = API_URL) -> None:
        self.api_url = api_url
        self.opener = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(http.cookiejar.CookieJar()))
        self.last_request = 0.0

    def request(self, *, post: bool = False, **params: str) -> dict:
        data = urllib.parse.urlencode({**params, "format": "json", "formatversion": "2"})
        request = urllib.request.Request(
            self.api_url if post else f"{self.api_url}?{data}",
            data=data.encode("utf-8") if post else None,
            headers={"User-Agent": USER_AGENT, "Accept": "application/json"},
        )
        for attempt in range(1, RATE_LIMIT_TRIES + 1):
            time.sleep(max(0.0, self.last_request + SECONDS_BETWEEN_REQUESTS - time.monotonic()))
            self.last_request = time.monotonic()
            try:
                with self.opener.open(request, timeout=TIMEOUT_SECONDS) as response:
                    result = json.loads(response.read())
                break
            except urllib.error.HTTPError as exc:
                if exc.code != 429 or attempt == RATE_LIMIT_TRIES:
                    raise WikiError(f"The wiki answered with error {exc.code} to {params.get('action')}") from exc
                time.sleep(retry_delay(exc.headers.get("Retry-After")))
            except (urllib.error.URLError, TimeoutError, json.JSONDecodeError) as exc:
                raise WikiError(f"No usable answer from the wiki to {params.get('action')}: {exc}") from exc
        if "error" in result:
            raise WikiError(f"{params.get('action')}: {result['error'].get('code')}: {result['error'].get('info')}")
        return result

    def page(self, title: str) -> dict | None:
        """Return text, revision, last editor and time of a page, or None if it doesn't exist."""
        result = self.request(
            action="query", titles=title, prop="revisions", rvprop="content|ids|user|timestamp", rvslots="main",
        )
        page = result["query"]["pages"][0]
        if page.get("missing"):
            return None
        revision = page["revisions"][0]
        return {
            "text": revision["slots"]["main"]["content"],
            "revid": revision["revid"],
            "user": revision.get("user", ""),
            "timestamp": revision["timestamp"],
        }


def retry_delay(retry_after: str | None) -> float:
    """Seconds to wait after "too many requests". The header may also hold a date; then wait a minute."""
    try:
        return max(1.0, float(retry_after or 60))
    except ValueError:
        return 60.0
