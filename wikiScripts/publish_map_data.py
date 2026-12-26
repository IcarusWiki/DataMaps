#!/usr/bin/env python3
"""Publish generated/*.json to the wiki's map data pages (Map:<Name>/Data and Map:<Name>/Plants/Data).

The files in this repo are the true version: edits made on the data pages by hand are overwritten.
All pages are checked before the first one is saved. If a check fails, nothing is published.
Afterwards the caches of the maps and of the articles that show them are cleared, on every run, because an earlier run
may have stopped halfway.
"""

from __future__ import annotations

import argparse
import json
import math
import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "consumerScripts"))

from resource_objects import load_config  # noqa: E402
from wiki_api import WikiClient, WikiError  # noqa: E402

LOSS_SHARE = 0.05
LOSS_COUNT = 2
MOVED_FAR = 1000.0
MAX_BYTES = 3_500_000  # the wiki's limit is 4 MB


def pages(config: dict, folder: Path = ROOT / "generated") -> list[tuple[Path, str, str]]:
    """Return file, data page and map page of every map."""
    found = []
    for name, entry in config["maps"].items():
        if entry["resources"]:
            found.append((folder / f"{name}.json", f"Map:{name}/Data", f"Map:{name}"))
        found.append((folder / f"{name}Plants.json", f"Map:{name}/Plants/Data", f"Map:{name}/Plants"))
    return found


def account_name(login_name: str) -> str | None:
    """A bot password's login is "Account@password name"; edits show only the account."""
    return login_name.split("@")[0].strip() or None


def _title(name: str) -> str:
    return name.replace("_", " ").strip()


def _page_text(page: dict) -> str:
    # The wiki reformats map pages when it saves them. This comes close to its format.
    return json.dumps(page, indent="\t", ensure_ascii=False)


def _read(page: dict | None) -> dict | None:
    """Return a page's data, or None if there is none or it isn't valid JSON."""
    try:
        return json.loads(page["text"]) if page else None
    except json.JSONDecodeError:
        return None


def _count_lost(old: list[dict], new: list[dict], stable_ids: bool) -> int:
    """Count old markers that are gone. With stable IDs, another ID or a far move counts too: it breaks links to the marker."""
    if not stable_ids:
        return len(old) - len(new)
    now = {marker["id"]: (marker["x"], marker["y"]) for marker in new}
    return sum(
        marker["id"] not in now or math.dist(now[marker["id"]], (marker["x"], marker["y"])) > MOVED_FAR for marker in old
    )


def find_problems(
    title: str, new: dict, before: dict | None, map_page: dict, allow_large_change: bool,
) -> list[str]:
    """Return the reasons why the page must not be published. `before` is the bot's last version, or None."""
    problems = []
    size = len(_page_text(new).encode("utf-8"))
    if size > MAX_BYTES:
        problems.append(f"{title} has {size / 1e6:.1f} MB, more than {MAX_BYTES / 1e6} MB")

    old_markers = {} if allow_large_change else (_read(before) or {}).get("markers", {})
    for group, markers in old_markers.items():
        new_markers = new["markers"].get(group, [])
        count, after = len(markers), len(new_markers)
        lost = _count_lost(markers, new_markers, stable_ids=not title.endswith("/Plants/Data"))
        if count and (after == 0 or (lost > LOSS_COUNT and lost > count * LOSS_SHARE)):
            problems.append(f"{title}: {group} would go from {count} to {after} markers; {lost} old ones are gone, renamed or moved far")

    try:
        shown = json.loads(map_page["text"])
    except json.JSONDecodeError as exc:
        return [*problems, f"The map page of {title} is not valid JSON: {exc}"]
    if title in map(_title, shown.get("include", [])):
        ids = {marker["id"] for markers in new["markers"].values() for marker in markers}
        own = {marker.get("id") for markers in shown.get("markers", {}).values() for marker in markers}
        if ids & own:
            problems.append(f"The map page that includes {title} already uses these IDs: {', '.join(sorted(ids & own))}")
    return problems


def publish(
    client, targets: list[tuple[Path, str, str]], summary: str, *,
    dry_run: bool, allow_large_change: bool, bot: str | None = None,
) -> int:
    """Check and publish all pages. Return the exit code."""
    if not dry_run:
        bot = client.login()
    problems, changed = [], []
    for path, title, map_title in targets:
        new = json.loads(path.read_text(encoding="utf-8"))
        live, map_page = client.page(title), client.page(map_title)
        if map_page is None:
            problems.append(f"{map_title} does not exist")
            continue
        before = live
        if live and bot and _title(live["user"]) != _title(bot):
            before = client.page(title, user=bot)  # markers that a person added or removed don't count as a loss
            if _read(live) != new:
                print(f"::warning::{title} was last edited by {live['user']}. Publishing overwrites that edit (revision {live['revid']}).")
        found = find_problems(title, new, before, map_page, allow_large_change)
        problems += found
        count = sum(map(len, new["markers"].values()))
        if found:
            state = "PROBLEM"
        elif live is None:
            state = "new page"
        elif _read(live) == new:
            state = "unchanged"
        else:
            state = "changed"
        if state in ("new page", "changed"):
            changed.append((title, new, live["revid"] if live else None))
        print(f"{title}: {count} markers, {state}")

    if problems:
        for problem in problems:
            print(f"::error::{problem}")
        print("Nothing was published. If a large loss is right, run the workflow by hand with allow_large_change.")
        return 1
    if dry_run:
        print(f"Dry run: {len(changed)} pages would be saved, nothing was changed.")
        return 0

    for title, new, base in changed:
        client.save(title, _page_text(new), summary, base)
        print(f"Saved {title}")
    maps = [map_title for _, _, map_title in targets]
    articles = {article for map_title in maps for article in client.embedders(map_title)} - set(maps)
    client.purge(maps)
    client.purge(sorted(articles))
    print(f"Saved {len(changed)} pages. Cleared the cache of {len(maps)} maps and {len(articles)} articles.")
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--summary", default="Automated update from https://github.com/IcarusWiki/DataMaps")
    parser.add_argument("--dry-run", action="store_true", help="Check everything, save nothing, no login needed")
    parser.add_argument("--allow-large-change", action="store_true", help="Accept the loss of many markers")
    args = parser.parse_args()

    username, password = os.environ.get("WIKIGG_USERNAME", ""), os.environ.get("WIKIGG_APP_PASSWORD", "")
    if not args.dry_run and not (username and password):
        print("::error::WIKIGG_USERNAME and WIKIGG_APP_PASSWORD must be set")
        return 1
    if args.dry_run and not username:
        print("No account given, so the dry run can't tell which data pages were edited by hand.")
    try:
        return publish(
            WikiClient(username, password), pages(load_config()), args.summary,
            dry_run=args.dry_run, allow_large_change=args.allow_large_change, bot=account_name(username),
        )
    except WikiError as exc:
        print(f"::error::{exc}")
        print("Pages saved before this error stay saved. Run the workflow again to finish.")
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
