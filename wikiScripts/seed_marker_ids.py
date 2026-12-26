#!/usr/bin/env python3
"""Fill mapData/marker-ids.json once from the wiki's hand-made maps, so their markers keep their IDs.

Don't run it again after the maps include generated data: the file is then the only record of the IDs.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "consumerScripts"))

from marker_ids import seed_ids  # noqa: E402
from resource_objects import group_of, load_config, load_resource_partials  # noqa: E402
from wiki_api import WikiReader  # noqa: E402


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--partials", type=Path, required=True, help="Folder with resources-*.json")
    parser.add_argument("--out", type=Path, default=ROOT / "mapData" / "marker-ids.json")
    args = parser.parse_args()
    if args.out.exists():
        raise SystemExit(f"{args.out} exists already. Its IDs must not change.")

    config, reader = load_config(), WikiReader()
    objects = load_resource_partials(args.partials)
    result = {}
    for name, entry in config["maps"].items():
        if not entry["resources"]:
            continue
        items = [{**item, "group": group} for item in objects[entry["world"]] if (group := group_of(item, config))]
        page = reader.page(f"Map:{name}")
        if page is None:
            raise SystemExit(f"Map:{name} does not exist")
        markers = json.loads(page["text"])["markers"]
        result[name], unmatched = seed_ids(items, markers, config)
        on_wiki = {marker["id"] for group in markers.values() for marker in group}
        new = [marker_id for marker_id in result[name]["ids"].values() if marker_id not in on_wiki]
        print(f"{name}: {len(items) - len(new)} IDs from the wiki, {len(new)} new, wiki IDs without object: {unmatched or 'none'}")
    args.out.write_text(json.dumps(result, indent=1) + "\n", encoding="utf-8", newline="\n")


if __name__ == "__main__":
    main()
