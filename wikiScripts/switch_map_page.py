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
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "consumerScripts"))

from publish_map_data import pages  # noqa: E402
from resource_objects import load_config  # noqa: E402
from wiki_api import WikiReader  # noqa: E402

SAME_PLACE = 100.0
NUDGED = 1.0
POSITION_FIELDS = ("x", "y")
GENERATED_ID = re.compile(r"\w+-\d+")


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


def _distance(first: dict, second: dict) -> float:
    return math.dist((first["x"], first["y"]), (second["x"], second["y"]))


def _match(markers: list[dict], candidates: list[dict], stable_ids: bool) -> dict[int, dict]:
    """Pair each wiki marker (by its index) with a generated one: by ID if IDs are stable, then by position.

    Every generated marker is used once, so a marker that an editor added beside it stays unmatched.
    """
    found: dict[int, dict] = {}
    left = {marker["id"]: marker for marker in candidates}
    if stable_ids:
        for index, marker in enumerate(markers):
            if marker.get("id") in left:
                found[index] = left.pop(marker["id"])

    def cell(marker: dict) -> tuple[int, int]:
        return math.floor(marker["x"] / SAME_PLACE), math.floor(marker["y"] / SAME_PLACE)

    cells: dict[tuple[int, int], list[dict]] = {}
    for candidate in left.values():
        cells.setdefault(cell(candidate), []).append(candidate)
    pairs = []
    for index, marker in enumerate(markers):
        if index in found:
            continue
        column, row = cell(marker)
        for near in ((column + dx, row + dy) for dx in (-1, 0, 1) for dy in (-1, 0, 1)):
            pairs += [
                (distance, index, candidate["id"]) for candidate in cells.get(near, [])
                if (distance := _distance(marker, candidate)) <= SAME_PLACE
            ]
    for _, index, marker_id in sorted(pairs):
        if index not in found and marker_id in left:
            found[index] = left.pop(marker_id)
    return found


def _without_amount(text: str) -> str:
    return re.sub(r"^(Amount of .*: )\d+$", r"\1", text)


def _looks_generated(marker: dict) -> bool:
    return bool(GENERATED_ID.fullmatch(str(marker.get("id")))) and _without_amount(marker.get("description", "")) != marker.get("description")


def _report_lines(report: dict, limit: int | None) -> list[str]:
    def some(entries: list[str]) -> str:
        shown = entries[:limit]
        return ", ".join(shown) + (" ..." if len(shown) < len(entries) else "")

    lines = [f"{group}: {len(rows)} markers are not in the data page: {some(rows)}" for group, rows in report["not_in_data"].items()]
    lines += [f"{group}: {len(rows)} markers move: {some(rows)}" for group, rows in report["moved"].items()]
    for group, changes in report["changed"].items():
        lines += [f"{group}: {len(rows)} x {change} [{some(rows)}]" for change, rows in changes.items()]
    return lines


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
    report = {"removed": {}, "not_in_data": {}, "changed": {}, "moved": {}}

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
        found = _match(markers, data["markers"][target], stable_ids)
        missing, moved, changes = [], [], {}
        for index, marker in enumerate(markers):
            label = str(marker.get("id"))
            other = found.get(index)
            if other is None:
                missing.append(marker)
                continue
            if (distance := _distance(marker, other)) > NUDGED:
                moved.append(f"{label} by {distance:.0f} units")
            ignored = POSITION_FIELDS if stable_ids else (*POSITION_FIELDS, "id")
            for field in dict.fromkeys([*marker, *other]):
                old, new = marker.get(field, "(none)"), other.get(field, "(none)")
                if field not in ignored and _without_amount(str(old)) != _without_amount(str(new)):
                    changes.setdefault(f"{field}: {old} -> {new}", []).append(label)
        report["removed"][name] = len(markers)
        if missing:
            # Markers that look hand-made come first, so they don't drown among outdated generated ones.
            missing.sort(key=_looks_generated)
            report["not_in_data"][name] = [f"{marker.get('id')} ({marker['x']}, {marker['y']})" for marker in missing]
        if changes:
            report["changed"][name] = changes
        if moved:
            report["moved"][name] = moved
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
    full_report = args.out.with_suffix(".report.txt")
    full_report.write_text("\n".join(_report_lines(report, None)) + "\n", encoding="utf-8", newline="\n")
    for line in _report_lines(report, 5):
        print(f"  {line}")
    print(f"  Full list: {full_report}")


if __name__ == "__main__":
    main()
