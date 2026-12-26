"""Turn the game's cave objects and cave templates into map markers.

A cave object in a Developer level has a place and names a template. The template holds the entrance, worms, deep ores and ore nodes.
"""

from __future__ import annotations

import json
import math
import re
from pathlib import Path

from resource_objects import actors_with_components

CAVE_CLASS = "BP_CavePrefab_C"
WORM_CLASS = "BP_CRE_CaveWorm_C"
ORE_NODE_PREFIX = "BPHV_"


def _asset_name(path: str) -> str:
    return path.strip("'").rsplit("/", 1)[-1].rsplit(".", 1)[-1]


def _numbers(value: dict | None, keys: tuple[str, ...], default: float) -> list[float]:
    return [(value or {}).get(key, default) for key in keys]


def read_caves(exports: list[dict], classes: list[tuple[str, str | None]], level: str) -> list[dict]:
    """Return the caves of one exported level. Object names repeat between levels, so the level is part of the name."""
    found = []
    for actor, _, component in actors_with_components(exports, classes, {CAVE_CLASS}):
        name = f"{level}/{actor['Name']}"
        template = (actor["Properties"].get("PrefabAsset") or {}).get("ObjectPath")
        if "RelativeLocation" not in component or not template:
            raise ValueError(f"{name} has no {'template' if not template else 'position'}")
        found.append({
            "object": name,
            "template": _asset_name(template),
            "location": _numbers(component["RelativeLocation"], ("X", "Y", "Z"), 0.0),
            "rotation": _numbers(component.get("RelativeRotation"), ("Pitch", "Yaw", "Roll"), 0.0),
            "scale": _numbers(component.get("RelativeScale3D"), ("X", "Y", "Z"), 1.0),
        })
    return sorted(found, key=lambda cave: cave["object"])


def read_template(export: dict) -> dict:
    """Return what a marker needs from one exported cave template. Missing parts are fine: not every template is used."""
    properties = export.get("Properties", {})
    entrances = properties.get("Entrances") or []
    worms = next(
        (entry["Value"] for entry in properties.get("CaveActorSpawnMap") or [] if _asset_name(entry["Key"]) == WORM_CLASS), {})
    nodes: dict[str, int] = {}
    for foliage in properties.get("Foliage") or []:
        name = _asset_name(foliage["FoliageType"]["AssetPathName"])
        if name.startswith(ORE_NODE_PREFIX):
            nodes[name] = nodes.get(name, 0) + len(foliage["Instances"])
    return {
        "entrance": _numbers(entrances[0]["Transform"]["Translation"], ("X", "Y", "Z"), 0.0) if entrances else None,
        "worms": [worms.get("MinSpawnNumber", 0), worms.get("MaxSpawnNumber", 0)],
        "deep_ores": len(properties.get("DeepMiningOreDeposit") or []),
        "nodes": nodes,
    }


def entrance_position(cave: dict, template: dict) -> tuple[float, float]:
    """Return where the cave's entrance is on the map. The template's place is relative to the cave, which can be turned and tilted."""
    pitch, yaw, roll = (math.radians(angle) for angle in cave["rotation"])
    sp, cp, sy, cy, sr, cr = math.sin(pitch), math.cos(pitch), math.sin(yaw), math.cos(yaw), math.sin(roll), math.cos(roll)
    # The first two rows of Unreal's rotation matrix, one entry per axis of the template
    to_x = (cp * cy, sr * sp * cy - cr * sy, -(cr * sp * cy + sr * sy))
    to_y = (cp * sy, sr * sp * sy + cr * cy, cy * sr - cr * sp * sy)
    offset = [place * size for place, size in zip(template["entrance"], cave["scale"])]
    x, y = (sum(part * factor for part, factor in zip(offset, row)) for row in (to_x, to_y))
    return cave["location"][0] + x, cave["location"][1] + y


def load_ore_lists(data_root: Path) -> dict[str, dict[str, int]]:
    """Read how often each ore occurs in each of the game's ore lists. Normal and dense nodes of an ore are added up."""
    table = json.loads((Path(data_root) / "InGameFiles" / "World" / "D_VoxelDistributionRegion.json").read_text(encoding="utf-8"))
    lists: dict[str, dict[str, int]] = {}
    for row in table["Rows"]:
        weights = lists[row["Name"]] = {}
        for key, weight in row.get("VoxelDistribution", {}).items():
            # Looks like (RowName="Lithium_Ore_Dense",DataTableName="D_VoxelSetupData")
            name = re.search(r'RowName="([^"]+)"', key)[1]
            ore = re.sub(r"(_Ore)?_(Normal|Dense)$", "", name)
            weights[ore] = weights.get(ore, 0) + weight
    return lists


def _shares(node_type: str, ore_lists: dict[str, dict[str, int]], settings: dict) -> dict[str, float] | None:
    """Return the share of each ore, or None if the ore list of the node type isn't known."""
    weights = ore_lists.get(settings["ore_lists"].get(node_type), {})
    total = sum(weights.values())
    return {ore: weight / total for ore, weight in weights.items() if weight} if total else None


def _chances(nodes: dict[str, int], ore_lists: dict[str, dict[str, int]], settings: dict) -> str:
    """Return the ores with their chances, or nothing if one node type isn't known."""
    chances: dict[str, float] = {}
    for node_type, count in nodes.items():
        shares = _shares(node_type, ore_lists, settings)
        if shares is None:
            return ""
        for ore, share in shares.items():
            chances[ore] = chances.get(ore, 0) + share * count / sum(nodes.values())

    def percent(chance: float) -> str:
        return f"{chance:.0%}" if chance >= 0.005 else "under 1%"

    return ", ".join(
        f"{settings['ore_names'].get(ore, ore.replace('_', ' ').lower())} {percent(chance)}"
        for ore, chance in sorted(chances.items(), key=lambda entry: round(-entry[1], 9))
    )


def cave_text(template: dict, ore_lists: dict[str, dict[str, int]], settings: dict) -> str:
    """Return the text of a cave's marker."""
    underwater = {name: count for name, count in template["nodes"].items() if name in settings["underwater_nodes"]}
    ordinary = {name: count for name, count in template["nodes"].items() if name not in underwater}
    low, high = template["worms"]
    worms = "none" if not high else str(high) if low == high else f"{low}-{high}"
    lines = [f"Ore nodes: {sum(ordinary.values())}", f"Worms: {worms}", f"Deep ores: {template['deep_ores']}"]
    if chances := _chances(ordinary, ore_lists, settings):
        lines.append(f"Chance per node: {chances}")
    if underwater:
        chances = _chances(underwater, ore_lists, settings)
        lines.append(f"Underwater nodes: {sum(underwater.values())}" + (f" ({chances})" if chances else ""))
    return f"<ul>{''.join(f'<li>{line}</li>' for line in lines)}</ul>"
