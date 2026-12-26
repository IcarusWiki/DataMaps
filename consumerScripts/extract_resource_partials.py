#!/usr/bin/env python3
"""Processor script for reading resource and cave positions from a single pak.

Runs in the Data workflow next to extract_plant_map_partials.py, with the same environment variables. It writes
`resources-<pak>.json` (from main levels) and `caves-<pak>.json` (from developer levels and cave templates), which
build_map_data.py turns into the wiki's map data. Many paks hold none of these; then it writes nothing.
"""

from __future__ import annotations

import argparse
import json
import os
import tempfile
from pathlib import Path

from caves import read_caves, read_template
from map_plants_common import (
    developer_levels,
    exported_json_path,
    exported_uexp_path,
    fail,
    filter_present_world_package_refs_in_pak,
    find_data_root,
    load_pak_asset_paths,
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


def cave_templates(pak_path: Path) -> list[str]:
    """List the pak's cave templates as package names."""
    return sorted(
        f"/Game/{path.removeprefix('Icarus/Content/').removesuffix('.uasset')}" for path in load_pak_asset_paths(pak_path)
        if path.startswith("Icarus/Content/Prefabs/Cave/CAVE_") and path.endswith(".uasset")
    )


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
    # Ue4Export fails if a listed map isn't in the pak, so look first.
    present = set(filter_present_world_package_refs_in_pak(pak_path, worlds)[0])
    main_levels = {world.world_id: world.package_refs[0] for world in worlds if world.package_refs[0] in present}
    cave_levels = {world.world_id: [ref for ref in developer_levels(world) if ref in present] for world in worlds}
    cave_levels = {world_id: refs for world_id, refs in cave_levels.items() if refs}
    templates = cave_templates(pak_path)
    levels = [*main_levels.values(), *(ref for refs in cave_levels.values() for ref in refs)]
    if not levels and not templates:
        print(f"[resources] No main level, developer level or cave template in {pak_name}, skipping.")
        return

    partial_dir.mkdir(parents=True, exist_ok=True)
    safe_name = pak_name.replace(" ", "_").replace("/", "_")

    def write(kind: str, content: dict) -> None:
        path = partial_dir / f"{kind}-{safe_name}.json"
        path.write_text(json.dumps(content, separators=(",", ":")) + "\n", encoding="utf-8", newline="\n")
        print(f"[resources] Wrote {path}")

    with tempfile.TemporaryDirectory(prefix="icarus-resources-", dir=work_root) as tmp:
        text, raw = Path(tmp) / "Text", Path(tmp) / "Raw"
        for mode, folder, refs in (("Text", text, [*levels, *templates]), ("Raw", raw, levels)):
            if refs:
                asset_list = Path(tmp) / f"{mode}.txt"
                write_asset_list(asset_list, mode, refs)
                run_ue4export(ue4export_exe, pak_path.parent, asset_list, folder)

        def exports_of(ref: str) -> list[dict]:
            path = exported_json_path(text, ref)
            if not path.is_file():
                fail(f"{pak_name} contains {ref}, but Ue4Export did not write it")
            return json.loads(path.read_text(encoding="utf-8-sig"))

        def classes_of(ref: str) -> list[tuple[str, str | None]]:
            path = exported_uexp_path(raw, ref).with_suffix(".umap")
            if not path.is_file():
                fail(f"{pak_name} contains {ref}, but Ue4Export did not write {path.name}")
            return read_export_classes(path)

        ref = ""
        try:
            resources = {}
            for world_id, ref in main_levels.items():
                resources[world_id] = read_resource_objects(exports_of(ref), classes_of(ref))
                print(f"[resources] {world_id}: {len(resources[world_id])} objects in {pak_name}")
            caves: dict[str, dict[str, list[dict]]] = {}
            for world_id, refs in cave_levels.items():
                caves[world_id] = {}
                for ref in refs:
                    level = ref.rsplit("/", 1)[-1]
                    caves[world_id][level] = read_caves(exports_of(ref), classes_of(ref), level)
                print(f"[resources] {world_id}: {sum(map(len, caves[world_id].values()))} caves in {len(refs)} levels of {pak_name}")
            found = {}
            for ref in templates:
                found[ref.rsplit("/", 1)[-1]] = read_template(exports_of(ref)[0])
        except (ValueError, KeyError, IndexError) as exc:
            fail(f"{ref}: {type(exc).__name__}: {exc}")

    if resources:
        write("resources", {"worlds": resources})
    if caves or found:
        if found:
            print(f"[resources] {len(found)} cave templates in {pak_name}")
        write("caves", {"worlds": caves, "templates": found})


if __name__ == "__main__":
    main()
