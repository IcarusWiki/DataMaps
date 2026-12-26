#!/usr/bin/env python3
"""Turn the resource, cave and plant positions of all paks into the wiki's map data pages.

Writes generated/<Map>.json (resources and caves) and generated/<Map>Plants.json, and adds new objects to mapData/marker-ids.json.
All choices are in mapData/config.json. Nothing is written if one map is missing or wrong.
"""

from __future__ import annotations

import argparse
import json
import math
import re
from collections import Counter
from pathlib import Path

from caves import cave_items, load_cave_partials, load_ore_lists
from map_plants_common import (
    PLANT_GROUPS,
    WorldConfig,
    cluster_world,
    fail,
    find_data_root,
    load_partial_positions,
    load_world_configs,
)
from marker_ids import assign_ids
from resource_objects import group_of, load_config, load_resource_partials

ROOT = Path(__file__).resolve().parents[1]
NOTE = (  # map pages can't hold comments; the wiki accepts any text under "custom" and doesn't show it on the map
    "Auto-generated from game data by https://github.com/IcarusWiki/DataMaps. Do not edit: changes here are overwritten. "
    "Add your own markers and settings on the map page that includes this page."
)
REMOVED_MARKER_DISTANCE = 500.0  # a marker moves a little when a plant is added near it


def _page(groups: dict, markers: dict, config: dict) -> dict:
    return {"$schema": config["schema"], "$fragment": True, "custom": {"note": NOTE}, "groups": groups, "markers": markers}


def _by_number(marker: dict) -> tuple:
    match = re.search(r"^(.*-)(\d+)$", marker["id"])
    return (0, match[1], int(match[2])) if match else (1, marker["id"], 0)


def resource_fragment(name: str, items: list[dict], ids: dict[str, str], config: dict) -> dict:
    """Build the data page for one map's resources. Groups keep the order of the config."""
    texts = config["maps"][name].get("texts", {})
    groups, markers = {}, {}
    for group_id, group in config["groups"].items():
        found = []
        for item in items:
            if item["group"] != group_id:
                continue
            marker_id = ids[item["object"]]
            marker = {
                "x": round(item["x"], 2),
                "y": round(item["y"], 2),
                "id": marker_id,
                "name": group["marker_name"].format(id=marker_id, n=marker_id.removeprefix(group["id_prefix"])),
                "description": item.get("text", texts.get(group_id, group["text"])),
            }
            if group["wikitext"]:
                marker["isWikitext"] = True
            marker["article"] = group["article"]
            found.append(marker)
        if found:
            groups[group_id] = {"name": group["name"], "size": [group["size"]] * 2, "icon": group["icon"]}
            markers[group_id] = sorted(found, key=_by_number)
    return _page(groups, markers, config)


def plant_fragment(name: str, clusters: dict[str, list[tuple[float, float, int]]], config: dict) -> dict:
    """Build the data page for one map's plants."""
    entry = config["maps"][name]
    left_out = config["without_plants_on_big_maps"] if entry["resources"] else []
    removed = entry.get("without_plant_markers", [])
    unused = list(removed)
    groups, markers = {}, {}
    for plant, positions in sorted(clusters.items()):
        if plant in left_out or not positions:
            continue
        meta = PLANT_GROUPS[plant]
        settings = config["plants"].get(plant, {})
        group_id = settings.get("group", plant)
        article = settings.get("article", group_id.replace("_", " "))
        found = []
        for index, (x, y, count) in enumerate(positions, start=1):
            matches = [
                spot for spot in removed
                if spot["plant"] == plant and math.dist((x, y), (spot["x"], spot["y"])) <= REMOVED_MARKER_DISTANCE
            ]
            if matches:
                unused = [spot for spot in unused if spot not in matches]
                continue
            marker = {
                "x": round(x, 2),
                "y": round(y, 2),
                "id": f"{plant}-{index}",
                "name": meta.display_name,
                "description": f"Amount of {meta.display_name}: {count}",
            }
            if article:
                marker["article"] = article
            found.append(marker)
        if found:
            groups[group_id] = {"name": meta.display_name, "size": list(meta.size), "icon": meta.icon}
            markers[group_id] = found
    for spot in unused:
        print(f"::warning::{name}: no {spot['plant']} marker at {spot['x']}, {spot['y']} to leave out. Check mapData/config.json.")
    return _page(groups, markers, config)


def leave_out_plants_outside(
    name: str, clusters: dict[str, list[tuple[float, float, int]]], bounds: tuple[float, float, float, float],
) -> dict[str, list[tuple[float, float, int]]]:
    """Drop markers just past the border. One stray plant must not stop the update of every map."""
    min_x, min_y, max_x, max_y = bounds
    kept = {}
    for plant, positions in clusters.items():
        kept[plant] = []
        for x, y, count in positions:
            if min_x <= x <= max_x and min_y <= y <= max_y:
                kept[plant].append((x, y, count))
            else:
                print(f"::warning::{name}: {plant} at {x:.0f}, {y:.0f} lies outside the map and is left out.")
    return kept


def check_fragment(name: str, fragment: dict, bounds: tuple[float, float, float, float]) -> None:
    min_x, min_y, max_x, max_y = bounds
    every = [marker for group in fragment["markers"].values() for marker in group]
    if not every:
        raise ValueError(f"{name} has no markers")
    for marker in every:
        if not (min_x <= marker["x"] <= max_x and min_y <= marker["y"] <= max_y):
            raise ValueError(f"{name}: {marker['id']} lies outside the map ({marker['x']}, {marker['y']})")
    twice = [marker_id for marker_id, count in Counter(marker["id"] for marker in every).items() if count > 1]
    if twice:
        raise ValueError(f"{name}: IDs used more than once: {', '.join(sorted(twice))}")


def write_fragment(path: Path, fragment: dict) -> None:
    """Write one marker per line, so Git shows exactly which markers changed."""
    def rows(entries: list[str], indent: str) -> str:
        return ",\n".join(indent + entry for entry in entries)

    def dump(value) -> str:
        return json.dumps(value, ensure_ascii=False)

    groups = rows([f"{dump(name)}: {dump(group)}" for name, group in fragment["groups"].items()], "    ")
    markers = rows(
        [f"{dump(name)}: [\n{rows([dump(marker) for marker in group], '      ')}\n    ]"
         for name, group in fragment["markers"].items()], "    ")
    head = rows([f"{dump(key)}: {dump(value)}" for key, value in fragment.items() if key not in ("groups", "markers")], "  ")
    text = f'{{\n{head},\n  "groups": {{\n{groups}\n  }},\n  "markers": {{\n{markers}\n  }}\n}}\n'
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8", newline="\n")


def build_all(
    resources: dict[str, list[dict]],
    plants: dict[str, dict[str, list[tuple[float, float, float]]]],
    caves: dict[str, list[dict]],
    worlds: list[WorldConfig],
    config: dict,
    ids_path: Path,
    out_dir: Path,
) -> None:
    by_id = {world.world_id: world for world in worlds}
    ids = json.loads(ids_path.read_text(encoding="utf-8")) if ids_path.exists() else {}
    pages: dict[str, dict] = {}
    for name, entry in config["maps"].items():
        world = by_id.get(entry["world"])
        if world is None:
            raise ValueError(f"{name} ({entry['world']}) is not in the game data")
        if entry["resources"]:
            if not resources.get(entry["world"]):
                raise ValueError(f"No resources found for {name}. Is its pak missing?")
            items = [
                {**item, "group": group} for item in resources[entry["world"]] if (group := group_of(item, config))
            ]
            if not caves.get(entry["world"]):
                raise ValueError(f"No caves found for {name}. Is their pak missing?")
            items += caves[entry["world"]]
            last = out_dir / f"{name}.json"
            previous = json.loads(last.read_text(encoding="utf-8"))["markers"] if last.exists() else {}
            ids[name] = assign_ids(items, ids.get(name, {"ids": {}, "retired": []}), config, previous)
            pages[name] = resource_fragment(name, items, ids[name]["ids"], config)
            check_fragment(name, pages[name], world.bounds)
        if not plants.get(entry["world"]):
            raise ValueError(f"No plants found for {name}. Is its pak missing?")
        page_name = f"{name}Plants"
        clusters = leave_out_plants_outside(name, cluster_world(world, plants[entry["world"]]), world.bounds)
        pages[page_name] = plant_fragment(name, clusters, config)
        check_fragment(page_name, pages[page_name], world.bounds)

    for page_name, page in pages.items():
        write_fragment(out_dir / f"{page_name}.json", page)
        print(f"{page_name}: {sum(map(len, page['markers'].values()))} markers in {len(page['groups'])} groups")
    ids_path.write_text(json.dumps(ids, indent=1) + "\n", encoding="utf-8", newline="\n")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--artifact-dir", type=Path, required=True, help="Folder with resource- and plant-map-partials")
    parser.add_argument("--data-root", help="Path to the Data repo root (defaults to autodetect)")
    parser.add_argument("--out-dir", type=Path, default=ROOT / "generated")
    parser.add_argument("--ids", type=Path, default=ROOT / "mapData" / "marker-ids.json")
    args = parser.parse_args()
    try:
        config = load_config()
        data_root = find_data_root(args.data_root)
        worlds = load_world_configs(data_root, [entry["world"] for entry in config["maps"].values()])
        caves, templates = load_cave_partials(args.artifact_dir / "resource-map-partials")
        build_all(
            load_resource_partials(args.artifact_dir / "resource-map-partials"),
            load_partial_positions(args.artifact_dir / "plant-map-partials"),
            cave_items(caves, templates, worlds, load_ore_lists(data_root), config),
            worlds, config, args.ids, args.out_dir,
        )
    except ValueError as exc:
        fail(str(exc))


if __name__ == "__main__":
    main()
