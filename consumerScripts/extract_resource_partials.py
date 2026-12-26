#!/usr/bin/env python3
"""Processor script for reading resource positions from a single pak.

Runs in the Data workflow next to extract_plant_map_partials.py, with the same environment variables. It writes
`resources-<pak>.json`, which build_map_data.py turns into the wiki's map data. Most paks hold no main level; then it
writes nothing.
"""

from __future__ import annotations

import argparse
import dataclasses
import json
import os
import tempfile
from pathlib import Path

from map_plants_common import (
    exported_json_path,
    exported_uexp_path,
    fail,
    filter_present_world_package_refs_in_pak,
    find_data_root,
    load_world_configs,
    run_ue4export,
    write_asset_list,
)
from resource_objects import load_config, read_resource_objects
from umap_classes import read_export_classes


def require_env(name: str) -> str:
    value = os.environ.get(name, "")
    if not value:
        fail(f"{name} must be set")
    return value


def main() -> None:
    parser = argparse.ArgumentParser(description="Read resource positions from the current pak.")
    parser.add_argument("--data-root", help="Path to the Data repo root (defaults to autodetect).")
    args = parser.parse_args()

    pak_path = Path(require_env("ICARUS_PAK_FILE"))
    work_root = require_env("ICARUS_PAK_WORK_ROOT")
    partial_dir = Path(require_env("ICARUS_PAK_ARTIFACT_ROOT"))
    ue4export_exe = require_env("UE4EXPORT_EXE")
    pak_name = os.environ.get("ICARUS_PAK_NAME") or pak_path.stem
    if not pak_path.is_file():
        fail(f"Pak file not found: {pak_path}")

    wanted = [entry["world"] for entry in load_config()["maps"].values() if entry["resources"]]
    worlds = load_world_configs(find_data_root(args.data_root), wanted)
    missing = set(wanted) - {world.world_id for world in worlds}
    if missing:
        fail(f"Maps not found in the game data: {', '.join(sorted(missing))}")
    # Only the main level holds resources. Ue4Export fails if a listed map isn't in the pak, so look first.
    worlds = [dataclasses.replace(world, package_refs=world.package_refs[:1]) for world in worlds]
    present, _ = filter_present_world_package_refs_in_pak(pak_path, worlds)
    main_levels = {world.world_id: world.package_refs[0] for world in worlds if world.package_refs[0] in present}
    if not main_levels:
        print(f"[resources] No main level in {pak_name}, skipping.")
        return

    found: dict[str, list[dict]] = {}
    with tempfile.TemporaryDirectory(prefix="icarus-resources-", dir=work_root) as tmp:
        for mode in ("Text", "Raw"):
            asset_list = Path(tmp) / f"{mode}.txt"
            write_asset_list(asset_list, mode, list(main_levels.values()))
            run_ue4export(ue4export_exe, pak_path.parent, asset_list, Path(tmp) / mode)
        for world_id, package_ref in main_levels.items():
            text_path = exported_json_path(Path(tmp) / "Text", package_ref)
            umap_path = exported_uexp_path(Path(tmp) / "Raw", package_ref).with_suffix(".umap")
            if not umap_path.is_file() or not text_path.is_file():
                fail(f"{pak_name} contains {umap_path.name}, but Ue4Export did not write it")
            exports = json.loads(text_path.read_text(encoding="utf-8-sig"))
            try:
                found[world_id] = read_resource_objects(exports, read_export_classes(umap_path))
            except ValueError as exc:
                fail(f"{world_id}: {exc}")
            print(f"[resources] {world_id}: {len(found[world_id])} objects in {pak_name}")

    partial_dir.mkdir(parents=True, exist_ok=True)
    safe_name = pak_name.replace(" ", "_").replace("/", "_")
    path = partial_dir / f"resources-{safe_name}.json"
    path.write_text(json.dumps({"worlds": found}, separators=(",", ":")) + "\n", encoding="utf-8", newline="\n")
    print(f"[resources] Wrote {path}")


if __name__ == "__main__":
    main()
