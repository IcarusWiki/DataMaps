"""Find veins, geysers and exotic spots in one exported map."""

from __future__ import annotations

import json
import re
from collections.abc import Collection, Iterator
from pathlib import Path

CONFIG_PATH = Path(__file__).resolve().parents[1] / "mapData" / "config.json"
NODE_CLASS = "BP_IcarusMetaSpawn_C"  # one class for several resources; its node tells which
RESOURCE_CLASSES = frozenset({
    "BP_DeepOreDepositSpawn_C",
    "BP_Deep_Mining_Ore_Deposit_High_Yeild_C",  # the game's own spelling
    NODE_CLASS,
    "BP_ExoticPlantSpawn_C",
    "BP_OilGeyser_C",
    "BP_EnzymeGeyser_C",
    "BP_MetaDeposit_Uranium_C",
})


def _property(export: dict, name: str, field: str):
    return (export.get("Properties", {}).get(name) or {}).get(field)


def actors_with_components(
    exports: list[dict], classes: list[tuple[str, str | None]], wanted: Collection[str],
) -> Iterator[tuple[dict, str, dict]]:
    """Yield each object of the wanted classes with its class and the properties of its root component, which hold its place."""
    if len(exports) != len(classes):
        raise ValueError(f"The export has {len(exports)} objects, but the header lists {len(classes)}")
    components = {(export.get("Outer"), export.get("Name")): export for export in exports}
    for export, (name, class_name) in zip(exports, classes):
        if class_name not in wanted:
            continue
        if export.get("Name") != name:
            raise ValueError(f"The export has {export.get('Name')} where the header lists {name}")
        # Looks like SceneComponent'World:PersistentLevel.BP_OilGeyser7.Root'
        path = _property(export, "RootComponent", "ObjectName") or ""
        component = components.get((name, re.split(r"[.:]", path.strip("'"))[-1]), {})
        yield export, class_name, component.get("Properties", {})


def read_resource_objects(exports: list[dict], classes: list[tuple[str, str | None]]) -> list[dict]:
    """Combine Ue4Export's objects of one map with their classes from the map's header."""
    found = []
    for export, class_name, component in actors_with_components(exports, classes, RESOURCE_CLASSES):
        location = component.get("RelativeLocation") or {}
        x, y = location.get("X"), location.get("Y")
        if x is None or y is None:
            raise ValueError(f"{export['Name']} ({class_name}) has no position")
        found.append({
            "object": export["Name"],
            "class": class_name,
            "x": x,
            "y": y,
            "node": _property(export, "Meta Node Handle", "RowName"),
            "spawn": _property(export, "Spawn_Identifier", "Value"),
        })
    return sorted(found, key=lambda item: item["object"])


def load_config(path: Path = CONFIG_PATH) -> dict:
    """Read mapData/config.json and check that no setting is missing."""
    config = json.loads(Path(path).read_text(encoding="utf-8"))
    required = {
        "maps": ("world", "resources"),
        "groups": ("name", "size", "icon", "id_prefix", "marker_name", "text", "wikitext", "article"),
        "plants": ("group",),
    }
    missing = [key for key in (*required, "schema", "ignored_classes", "without_plants_on_big_maps") if key not in config]
    for section, keys in required.items():
        for name, entry in config.get(section, {}).items():
            missing += [f"{section}.{name}.{key}" for key in keys if key not in entry]
    missing += [
        f"groups.{name}.(exactly one of class, nodes, caves)" for name, group in config.get("groups", {}).items()
        if sum(kind in group for kind in ("class", "nodes", "caves")) != 1
    ]
    missing += [f"caves.{key}" for key in ("ore_lists", "underwater_nodes", "ore_names") if key not in config.get("caves", {})]
    if missing:
        raise ValueError(f"{path} lacks: {', '.join(missing)}")
    return config


def group_of(item: dict, config: dict) -> str | None:
    """Return the marker group of a resource object, or None if the config leaves its class out on purpose."""
    if item["class"] in config["ignored_classes"]:
        return None
    for name, group in config["groups"].items():
        if item["class"] == group.get("class") or (item["class"] == NODE_CLASS and item["node"] in group.get("nodes", ())):
            return name
    raise ValueError(f"{item['object']} ({item['class']}, node {item['node']}) fits no group in mapData/config.json")


def load_resource_partials(folder: Path) -> dict[str, list[dict]]:
    """Combine the resources-*.json files of all paks: world ID to objects."""
    worlds: dict[str, list[dict]] = {}
    for path in sorted(Path(folder).rglob("resources-*.json")):
        for world_id, items in json.loads(path.read_text(encoding="utf-8"))["worlds"].items():
            if world_id in worlds:
                raise ValueError(f"{world_id} was found in more than one pak; {path.name} is the second")
            worlds[world_id] = items
    return worlds
