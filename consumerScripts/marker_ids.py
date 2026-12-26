"""Give every resource marker an ID that never changes, so links to a marker keep working.

mapData/marker-ids.json stores, per map, which game object has which ID. An ID stays with its object even if the object is
moved or removed. If the game renames an object, the new one takes over the ID. "retired" lists IDs that were on the wiki without an object in the game. No ID is given out twice.
"""

from __future__ import annotations

import math
import re

SAME_POSITION = 1.0
SLIGHTLY_MOVED = 200.0


def _next_number(prefix: str, used: set[str]) -> int:
    numbers = (re.fullmatch(re.escape(prefix) + r"(\d+)", marker_id) for marker_id in used)
    return max((int(match[1]) for match in numbers if match), default=0) + 1


def _take_over_ids(items: list[dict], ids: dict[str, str], config: dict, previous: dict[str, list[dict]]) -> None:
    """Give new objects the ID of a vanished one that is the same spot: same place and group, or same spawn name."""
    present = {item["object"] for item in items}
    vanished = {marker_id: name for name, marker_id in ids.items() if name not in present}
    new = sorted((item for item in items if item["object"] not in ids), key=lambda item: item["object"])

    def take_over(item: dict, marker_id: str) -> None:
        del ids[vanished.pop(marker_id)]
        ids[item["object"]] = marker_id

    for item in new:
        for marker in previous.get(item["group"], []):
            if marker["id"] in vanished and math.dist((item["x"], item["y"]), (marker["x"], marker["y"])) <= SAME_POSITION:
                take_over(item, marker["id"])
                break
    for item in new:
        if item["object"] not in ids and item["spawn"] in vanished and config["groups"][item["group"]]["marker_name"] == "{id}":
            take_over(item, item["spawn"])


def assign_ids(items: list[dict], known: dict, config: dict, previous: dict[str, list[dict]] | None = None) -> dict:
    """Return the map's updated entry. Known objects keep their ID, new ones get the next free one.

    `previous` holds the markers of the last build by group. It tells where vanished objects were.
    """
    ids = dict(known["ids"])
    _take_over_ids(items, ids, config, previous or {})
    used = set(ids.values()) | set(known["retired"])
    for item in sorted(items, key=lambda item: item["object"]):
        if item["object"] in ids:
            continue
        group = config["groups"][item["group"]]
        spawn = item["spawn"]
        if group["marker_name"] == "{id}" and spawn not in (None, "", "None") and spawn not in used:
            marker_id = spawn
        else:
            prefix = item.get("id_prefix", group["id_prefix"])
            marker_id = f"{prefix}{_next_number(prefix, used)}"
        ids[item["object"]] = marker_id
        used.add(marker_id)
    return {"ids": dict(sorted(ids.items())), "retired": sorted(known["retired"])}


def seed_ids(items: list[dict], wiki_markers: dict[str, list[dict]], config: dict) -> tuple[dict, list[str]]:
    """Take over the IDs of the wiki's hand-made map. Also return the wiki IDs that no object matches."""
    ids: dict[str, str] = {}
    left: dict[tuple[str, str], dict] = {
        (group, marker["id"]): marker for group in config["groups"] for marker in wiki_markers.get(group, [])
    }

    def claim(item: dict, marker_id: str) -> None:
        ids[item["object"]] = marker_id
        del left[item["group"], marker_id]

    def claim_nearest(limit: float) -> None:
        pairs = sorted(
            (math.dist((item["x"], item["y"]), (marker["x"], marker["y"])), item["object"], marker_id, index)
            for index, item in enumerate(items) if item["object"] not in ids
            for (group, marker_id), marker in left.items()
            if group == item["group"] and abs(item["x"] - marker["x"]) <= limit and abs(item["y"] - marker["y"]) <= limit
        )
        for distance, name, marker_id, index in pairs:
            if distance <= limit and name not in ids and (items[index]["group"], marker_id) in left:
                claim(items[index], marker_id)

    claim_nearest(SAME_POSITION)
    for item in sorted(items, key=lambda item: item["object"]):
        if item["object"] not in ids and (item["group"], item["spawn"]) in left:
            claim(item, item["spawn"])
    claim_nearest(SLIGHTLY_MOVED)

    unmatched = sorted(marker_id for _, marker_id in left)
    return assign_ids(items, {"ids": ids, "retired": unmatched}, config), unmatched


def add_group_ids(
    known: dict, items: list[dict], wiki_markers: list[dict], group: str, config: dict,
) -> tuple[dict, list[str]]:
    """Take over the wiki's IDs for one more group. Also return the wiki IDs that no object matches."""
    added, unmatched = seed_ids(items, {group: wiki_markers}, config)
    if twice := sorted(added["ids"].keys() & known["ids"].keys()):
        raise ValueError(f"These objects have an ID already: {', '.join(twice[:5])}")
    taken = set(known["ids"].values()) | set(known["retired"])
    if used := sorted(taken & {*added["ids"].values(), *added["retired"]}):
        raise ValueError(f"These IDs are used already: {', '.join(used)}")
    return {
        "ids": dict(sorted({**known["ids"], **added["ids"]}.items())),
        "retired": sorted([*known["retired"], *added["retired"]]),
    }, unmatched
