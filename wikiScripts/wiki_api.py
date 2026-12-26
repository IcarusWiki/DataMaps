"""Read and save pages of the ICARUS Wiki through its API."""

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
PURGE_BATCH = 20
PURGE_TRIES = 4
PURGE_WAIT_SECONDS = 61  # the wiki limits purges per minute and skips pages above the limit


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

    def page(self, title: str, user: str | None = None) -> dict | None:
        """Return text, revision, editor and time of a page's latest version, or None if it doesn't exist.

        With `user`, return the latest version that this user saved.
        """
        by_user = {"rvuser": user, "rvlimit": "1"} if user else {}
        result = self.request(
            action="query", titles=title, prop="revisions", rvprop="content|ids|user|timestamp", rvslots="main",
            **by_user,
        )
        page = result["query"]["pages"][0]
        if page.get("missing") or not page.get("revisions"):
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


class WikiClient(WikiReader):
    """Saves pages as the organization's bot."""

    def __init__(self, username: str, password: str, api_url: str = API_URL) -> None:
        super().__init__(api_url)
        self.username = username
        self.password = password
        self.token = ""

    def login(self) -> str:
        """Log in and return the account's name."""
        tokens = self.request(action="query", meta="tokens", type="login")["query"]["tokens"]
        result = self.request(
            post=True, action="login", lgname=self.username, lgpassword=self.password, lgtoken=tokens["logintoken"],
        )["login"]
        if result.get("result") != "Success":
            raise WikiError(f"Login failed: {result.get('result')}")
        info = self.request(action="query", meta="userinfo|tokens", uiprop="rights", type="csrf")["query"]
        if "bot" not in info["userinfo"].get("rights", []):
            raise WikiError("The account has no bot right. Check its groups and the grants of its bot password.")
        self.token = info["tokens"]["csrftoken"]
        return info["userinfo"]["name"]

    def save(self, title: str, text: str, summary: str, base: int | None) -> None:
        """Save a page on top of revision `base`, or create it if `base` is None. Fails if someone saved in between."""
        condition = {"createonly": "1"} if base is None else {"nocreate": "1", "baserevid": str(base)}
        result = self.request(
            post=True, action="edit", title=title, text=text, summary=summary, bot="1", token=self.token,
            **{"assert": "bot"}, **condition,
        )
        if result.get("edit", {}).get("result") != "Success":
            raise WikiError(f"{title} was not saved: {result}")

    def embedders(self, title: str) -> list[str]:
        """Return every page that shows this map."""
        found: list[str] = []
        more: dict[str, str] = {}
        while True:
            result = self.request(action="query", list="embeddedin", eititle=title, eilimit="500", **more)
            found += [page["title"] for page in result["query"]["embeddedin"]]
            if "continue" not in result:
                return found
            more = result["continue"]

    def purge(self, titles: list[str]) -> None:
        """Clear the cache of pages."""
        left = list(titles)
        for attempt in range(PURGE_TRIES):
            if attempt:
                time.sleep(PURGE_WAIT_SECONDS)
            skipped = []
            for start in range(0, len(left), PURGE_BATCH):
                result = self.request(post=True, action="purge", titles="|".join(left[start:start + PURGE_BATCH]))
                skipped += [page["title"] for page in result["purge"] if not page.get("purged") and not page.get("missing")]
            if not skipped:
                return
            left = skipped
        raise WikiError(f"The cache of these pages could not be cleared: {', '.join(left)}")
