"""Find veins, geysers and exotic spots in one exported map."""

from __future__ import annotations

import re

RESOURCE_CLASSES = frozenset({
    "BP_DeepOreDepositSpawn_C",
    "BP_Deep_Mining_Ore_Deposit_High_Yeild_C",  # the game's own spelling
    "BP_IcarusMetaSpawn_C",
    "BP_ExoticPlantSpawn_C",
    "BP_OilGeyser_C",
    "BP_EnzymeGeyser_C",
    "BP_MetaDeposit_Uranium_C",
})


def _property(export: dict, name: str, field: str):
    return (export.get("Properties", {}).get(name) or {}).get(field)


def read_resource_objects(exports: list[dict], classes: list[tuple[str, str | None]]) -> list[dict]:
    """Combine Ue4Export's objects of one map with their classes from the map's header."""
    if len(exports) != len(classes):
        raise ValueError(f"The export has {len(exports)} objects, but the header lists {len(classes)}")
    components = {(export.get("Outer"), export.get("Name")): export for export in exports}

    found = []
    for export, (name, class_name) in zip(exports, classes):
        if class_name not in RESOURCE_CLASSES:
            continue
        if export.get("Name") != name:
            raise ValueError(f"The export has {export.get('Name')} where the header lists {name}")
        # Looks like SceneComponent'World:PersistentLevel.BP_OilGeyser7.Root'
        path = _property(export, "RootComponent", "ObjectName") or ""
        component = components.get((name, re.split(r"[.:]", path.strip("'"))[-1]), {})
        x, y = _property(component, "RelativeLocation", "X"), _property(component, "RelativeLocation", "Y")
        if x is None or y is None:
            raise ValueError(f"{name} ({class_name}) has no position")
        found.append({
            "object": name,
            "class": class_name,
            "x": x,
            "y": y,
            "node": _property(export, "Meta Node Handle", "RowName"),
            "spawn": _property(export, "Spawn_Identifier", "Value"),
        })
    return sorted(found, key=lambda item: item["object"])
