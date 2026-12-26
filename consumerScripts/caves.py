"""Turn the game's cave objects and cave templates into map markers.

A cave object in a Developer level has a place and names a template. The template holds the entrance, worms, deep ores and ore nodes.
"""

from __future__ import annotations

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
