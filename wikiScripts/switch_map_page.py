#!/usr/bin/env python3
"""Write the new text of a map page that includes its data page. Saves nothing on the wiki.

Example: python wikiScripts/switch_map_page.py "Map:Styx" --out styx.json
Read the report before saving the text: it lists markers and texts that the data page doesn't have.
"""

from __future__ import annotations

import argparse
import json
import math
import re
import sys
from collections import Counter
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "consumerScripts"))

from publish_map_data import pages  # noqa: E402
from resource_objects import load_config  # noqa: E402
from wiki_api import WikiReader  # noqa: E402

SAME_PLACE = 100.0
TEXT_FIELDS = ("name", "description", "article")


def old_group_names(config: dict) -> dict[str, str]:
    """Group names that the wiki's plant maps used before, and the new ones."""
    return {plant: settings["group"] for plant, settings in config["plants"].items()}


def _comparable(field: str, value):
    if field == "size":
        return value if isinstance(value, list) else [value, value]
    if field == "icon":
        name = value.replace("_", " ").strip()
        return name[:1].upper() + name[1:]
    return value


def _counterpart(marker: dict, candidates: list[dict], stable_ids: bool) -> dict | None:
    """Find the same marker in the data page: by ID if IDs are stable, else (or if it's not there) by position."""
    if stable_ids:
        for other in candidates:
            if other["id"] == marker.get("id"):
                return other
    here = (marker["x"], marker["y"])
    near = min(candidates, key=lambda other: math.dist(here, (other["x"], other["y"])), default=None)
    return near if near and math.dist(here, (near["x"], near["y"])) <= SAME_PLACE else None


def _without_amount(text: str) -> str:
    return re.sub(r"^(Amount of .*: )\d+$", r"\1", text)


def switch_page(
    live: dict, data: dict, data_title: str, old_groups: dict[str, str], *, stable_ids: bool = True,
) -> tuple[dict, dict]:
    """Return the new map page and a report. Settings that editors changed stay on the map page.

    Plant IDs are only running numbers, so pass stable_ids=False for plant maps.
    """
    include = list(live.get("include", []))
    if data_title not in include:
        include.append(data_title)
    page = {"$schema": live["$schema"], "include": include}
    page.update({key: value for key, value in live.items() if key not in page})
    page["groups"], page["markers"] = {}, {}
    report = {"removed": {}, "not_in_data": {}, "text_changed": {}}

    for name, group in live.get("groups", {}).items():
        target = old_groups.get(name, name)
        if target not in data["groups"]:
            page["groups"][name] = group
            continue
        own = {
            field: value for field, value in group.items()
            if _comparable(field, value) != _comparable(field, data["groups"][target].get(field))
        }
        if own:
            page["groups"][target] = own

    for name, markers in live.get("markers", {}).items():
        target = old_groups.get(name, name)
        if target not in data["markers"]:
            page["markers"][name] = markers
            continue
        candidates = data["markers"][target]
        missing, changes = [], Counter()
        for marker in markers:
            other = _counterpart(marker, candidates, stable_ids)
            if other is None:
                missing.append(f"{marker.get('id')} ({marker['x']}, {marker['y']})")
                continue
            for field in TEXT_FIELDS:
                old, new = marker.get(field, ""), other.get(field, "")
                if _without_amount(old) != _without_amount(new):
                    changes[f"{field}: {old} -> {new}"] += 1
        report["removed"][name] = len(markers)
        if missing:
            report["not_in_data"][name] = missing
        if changes:
            report["text_changed"][name] = dict(changes)
    return page, report


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("page", help='Map page, such as "Map:Styx" or "Map:Styx/Plants"')
    parser.add_argument("--out", type=Path, required=True, help="File for the new page text")
    args = parser.parse_args()

    config = load_config()
    found = [entry for entry in pages(config) if entry[2] == args.page]
    if not found:
        raise SystemExit(f"{args.page} has no data page. Maps: {', '.join(entry[2] for entry in pages(config))}")
    path, data_title, map_title = found[0]
    live = WikiReader().page(map_title)
    if live is None:
        raise SystemExit(f"{map_title} does not exist")
    is_plants = map_title.endswith("/Plants")
    page, report = switch_page(
        json.loads(live["text"]), json.loads(path.read_text(encoding="utf-8")), data_title,
        old_group_names(config) if is_plants else {}, stable_ids=not is_plants,
    )
    args.out.write_text(json.dumps(page, indent="\t", ensure_ascii=False) + "\n", encoding="utf-8", newline="\n")

    print(f"{map_title} (revision {live['revid']} by {live['user']}): new text in {args.out}")
    print(f"  Markers that now come from the data page: {sum(report['removed'].values())}")
    print(f"  Stays on the page: groups {page['groups']}, markers {({k: len(v) for k, v in page['markers'].items()})}")
    for group, markers in report["not_in_data"].items():
        print(f"  {group}: {len(markers)} markers are not in the data page: {', '.join(markers[:10])}{' ...' if len(markers) > 10 else ''}")
    for group, changes in report["text_changed"].items():
        for change, count in changes.items():
            print(f"  {group}: {count} x {change}")


if __name__ == "__main__":
    main()
