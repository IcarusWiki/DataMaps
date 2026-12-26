#!/usr/bin/env python3
"""Take over marker IDs from the wiki's hand-made maps into mapData/marker-ids.json, so their markers keep their IDs.

Used once for all resources (2026-12) and once for the caves: `--group Caves` adds one group to the existing file.
Run it before the map pages include generated data of that group: afterwards the file is the only record of the IDs.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "consumerScripts"))

from caves import cave_items, load_cave_partials, load_ore_lists  # noqa: E402
from map_plants_common import find_data_root, load_world_configs  # noqa: E402
from marker_ids import add_group_ids, seed_ids  # noqa: E402
from resource_objects import group_of, load_config, load_resource_partials  # noqa: E402
from wiki_api import WikiReader  # noqa: E402


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--partials", type=Path, required=True, help="Folder with resources-*.json and caves-*.json")
    parser.add_argument("--group", help="Add only this group to the existing file")
    parser.add_argument("--data-root", help="Path to the Data repo root (defaults to autodetect)")
    parser.add_argument("--out", type=Path, default=ROOT / "mapData" / "marker-ids.json")
    args = parser.parse_args()
    if args.out.exists() != bool(args.group):
        raise SystemExit(f"{args.out} exists already. Its IDs must not change." if args.out.exists() else f"{args.out} is missing")

    config, reader = load_config(), WikiReader()
    if args.group and args.group not in config["groups"]:
        raise SystemExit(f"Unknown group. Groups: {', '.join(config['groups'])}")
    data_root = find_data_root(args.data_root)
    worlds = load_world_configs(data_root, [entry["world"] for entry in config["maps"].values()])
    objects = load_resource_partials(args.partials)
    caves = cave_items(*load_cave_partials(args.partials), worlds, load_ore_lists(data_root), config)
    result = json.loads(args.out.read_text(encoding="utf-8")) if args.group else {}
    for name, entry in config["maps"].items():
        if not entry["resources"]:
            continue
        items = [{**item, "group": group} for item in objects[entry["world"]] if (group := group_of(item, config))]
        items += caves[entry["world"]]
        page = reader.page(f"Map:{name}")
        if page is None:
            raise SystemExit(f"Map:{name} does not exist")
        markers = json.loads(page["text"])["markers"]
        if args.group:
            items = [item for item in items if item["group"] == args.group]
            result[name], unmatched = add_group_ids(result[name], items, markers.get(args.group, []), args.group, config)
        else:
            result[name], unmatched = seed_ids(items, markers, config)
        on_wiki = {marker["id"] for group in markers.values() for marker in group}
        new = [item["object"] for item in items if result[name]["ids"][item["object"]] not in on_wiki]
        print(f"{name}: {len(items) - len(new)} IDs from the wiki, {len(new)} new, wiki IDs without object: {unmatched or 'none'}")
    args.out.write_text(json.dumps(result, indent=1) + "\n", encoding="utf-8", newline="\n")


if __name__ == "__main__":
    main()
