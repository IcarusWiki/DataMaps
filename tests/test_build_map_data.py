import json

import pytest

from conftest import EXAMPLE_CONFIG

from build_map_data import build_all, check_fragment, plant_fragment, resource_fragment, write_fragment
from map_plants_common import WorldConfig
from resource_objects import load_config

CONFIG = load_config(EXAMPLE_CONFIG)
BOUNDS = (-400000.0, -400000.0, 400000.0, 400000.0)
ITEMS = [
    {"object": "Vein10", "group": "DOVs", "x": 5.0, "y": 6.0},
    {"object": "TestVein", "group": "DOVs", "x": 7.0, "y": 8.0},
    {"object": "Vein1", "group": "DOVs", "x": -260444.4531, "y": -106392.789},
    {"object": "Vein2", "group": "DOVs", "x": 3.0, "y": 4.0},
    {"object": "Spot", "group": "Exotics", "x": 1.0, "y": 2.0},
]
IDS = {"Vein1": "DOV-1", "Vein2": "DOV-2", "Vein10": "DOV-10", "TestVein": "DOV-TestDeepOreDeposit3", "Spot": "OLY_C2"}


def test_resource_fragment():
    page = resource_fragment("Olympus", ITEMS, IDS, CONFIG)
    assert page["$fragment"] is True
    assert list(page) == ["$schema", "$fragment", "custom", "groups", "markers"]
    assert "Do not edit" in page["custom"]["note"]
    assert page["groups"]["DOVs"] == {"name": "Deep Ore Veins", "size": [30, 30], "icon": "Icon deep-mining.png"}
    assert page["markers"]["DOVs"][0] == {
        "x": -260444.45, "y": -106392.79, "id": "DOV-1", "name": "Vein #1",
        "description": "Deep Ore Veins can have a different selection of resources.",
        "isWikitext": True, "article": "Deep Ore Veins",
    }
    assert [marker["id"] for marker in page["markers"]["DOVs"]] == ["DOV-1", "DOV-2", "DOV-10", "DOV-TestDeepOreDeposit3"]
    assert page["markers"]["DOVs"][3]["name"] == "Vein #TestDeepOreDeposit3"


def test_exotic_has_its_id_as_name_and_the_text_of_its_map():
    marker = resource_fragment("Styx", ITEMS, IDS, CONFIG)["markers"]["Exotics"][0]
    assert marker == {
        "x": 1.0, "y": 2.0, "id": "OLY_C2", "name": "OLY_C2",
        "description": "An Exotic Deposit is possible at this location. Only three are active on Styx at a time.",
        "article": "Exotics#Deposits",
    }
    other = resource_fragment("Prometheus", ITEMS, IDS, CONFIG)["markers"]["Exotics"][0]
    assert other["description"] == "An Exotic Deposit is possible at this location."


def test_cave_marker():
    items = [
        {"object": name, "group": "Caves", "x": 1.0, "y": 2.0, "id_prefix": name[0] + "-", "text": f"<ul>{name}</ul>"}
        for name in ("Red/A", "Blue/A", "Blue/B")
    ]
    page = resource_fragment("Styx", items, {"Red/A": "R-1", "Blue/A": "B-10", "Blue/B": "B-2"}, CONFIG)
    assert page["groups"] == {"Caves": {"name": "Caves", "size": [40, 40], "icon": "Icon caves.png"}}
    assert [marker["id"] for marker in page["markers"]["Caves"]] == ["B-2", "B-10", "R-1"]
    assert page["markers"]["Caves"][2] == {
        "x": 1.0, "y": 2.0, "id": "R-1", "name": "R-1", "description": "<ul>Red/A</ul>", "isWikitext": True, "article": "Caves",
    }


def test_group_without_markers_is_left_out():
    page = resource_fragment("Olympus", ITEMS, IDS, CONFIG)
    assert list(page["groups"]) == list(page["markers"]) == ["DOVs", "Exotics"]


def test_plant_group_and_article():
    page = plant_fragment("Olympus", {"Beans": [(1.0, 2.004, 11)]}, CONFIG)
    assert page["$fragment"] is True
    assert page["groups"] == {"Soy_Bean": {"name": "Soy Beans", "size": [40, 40], "icon": "ITEM Bean.png"}}
    assert page["markers"]["Soy_Bean"] == [{
        "x": 1.0, "y": 2.0, "id": "Beans-1", "name": "Soy Beans",
        "description": "Amount of Soy Beans: 11", "article": "Soy Bean",
    }]


def test_plant_links_go_to_the_page_not_to_the_plural():
    page = plant_fragment("Olympus", {"Avocado": [(1.0, 2.0, 1)], "Kiwi": [(1.0, 2.0, 1)]}, CONFIG)
    assert page["markers"]["Avocado"][0]["article"] == "Avocado"
    assert page["markers"]["Kiwifruit"][0]["article"] == "Kiwifruit"


def test_conifer_flower_only_on_outposts_and_without_link():
    clusters = {"ConiferFlower": [(1.0, 2.0, 3)], "Wheat": [(1.0, 2.0, 3)]}
    assert list(plant_fragment("Styx", clusters, CONFIG)["markers"]) == ["Wheat"]
    outpost = plant_fragment("Arcwood", clusters, CONFIG)
    assert "article" not in outpost["markers"]["Conifer_Flower"][0]


def test_removed_tomato_stays_away(capsys):
    clusters = {"Tomato": [(-58699.9, -33215.0, 2), (5.0, 5.0, 1)]}
    markers = plant_fragment("Elysium", clusters, CONFIG)["markers"]["Tomato"]
    assert [marker["x"] for marker in markers] == [5.0]
    assert "warning" not in capsys.readouterr().out.lower()


def test_removed_marker_that_no_longer_matches_is_reported(capsys):
    page = plant_fragment("Elysium", {"Tomato": [(5.0, 5.0, 1)]}, CONFIG)
    assert len(page["markers"]["Tomato"]) == 1
    assert "::warning" in (out := capsys.readouterr().out) and "Tomato" in out and "Elysium" in out


def fragment(*markers):
    return {"markers": {"A": [{"id": marker_id, "x": x, "y": 0.0} for marker_id, x in markers]}}


def test_removed_tomato_stays_away_if_its_group_shifts():
    """One more plant nearby moves the marker a little; it is still the removed one."""
    clusters = {"Tomato": [(-58679.0, -33200.0, 3), (5.0, 5.0, 1)]}
    assert len(plant_fragment("Elysium", clusters, CONFIG)["markers"]["Tomato"]) == 1


def test_marker_outside_the_map_stops():
    with pytest.raises(ValueError, match="Styx.*DOV-9.*400001"):
        check_fragment("Styx", fragment(("DOV-9", 400001.0)), BOUNDS)


def test_duplicate_id_stops():
    with pytest.raises(ValueError, match="Styx.*DOV-9"):
        check_fragment("Styx", fragment(("DOV-9", 1.0), ("DOV-9", 2.0)), BOUNDS)


def test_file_is_plain_json_with_one_marker_per_line(tmp_path):
    page = resource_fragment("Olympus", ITEMS, IDS, CONFIG)
    write_fragment(tmp_path / "a.json", page)
    text = (tmp_path / "a.json").read_text(encoding="utf-8")
    assert json.loads(text) == page
    assert [line for line in text.splitlines() if '"DOV-1"' in line][0].strip().startswith('{"x": -260444.45, "y": -106392.79')


WORLDS = [
    WorldConfig(entry["world"], name, BOUNDS, ()) for name, entry in CONFIG["maps"].items()
]


def inputs():
    resources = {
        entry["world"]: [
            {"object": f"Vein{n}", "class": "BP_DeepOreDepositSpawn_C", "x": n * 10.0, "y": 0.0, "node": None, "spawn": None}
            for n in range(1, 4)
        ]
        for entry in CONFIG["maps"].values() if entry["resources"]
    }
    plants = {
        entry["world"]: {"Tomato": [(-58699.54, -33215.33, 0.0)], "Wheat": [(1.0, 1.0, 0.0), (50.0, 1.0, 0.0), (90000.0, 1.0, 0.0)]}
        for entry in CONFIG["maps"].values()
    }
    caves = {
        entry["world"]: [
            {"object": f"Red/Cave{n}", "group": "Caves", "x": n * 10.0, "y": 5.0, "spawn": None, "id_prefix": "R-", "text": f"Cave {n}"}
            for n in range(1, 3)
        ]
        for entry in CONFIG["maps"].values() if entry["resources"]
    }
    return resources, plants, caves


def test_all_maps_are_written(tmp_path):
    build_all(*inputs(), WORLDS, CONFIG, tmp_path / "ids.json", tmp_path / "out")
    names = sorted(path.name for path in (tmp_path / "out").iterdir())
    assert len(names) == 11 and "Olympus.json" in names and "ArcwoodPlants.json" in names and "Arcwood.json" not in names
    ids = json.loads((tmp_path / "ids.json").read_text())
    assert ids["Styx"]["ids"] == {
        "Red/Cave1": "R-1", "Red/Cave2": "R-2", "Vein1": "DOV-1", "Vein2": "DOV-2", "Vein3": "DOV-3"}


def test_same_input_in_other_order_gives_the_same_files(tmp_path):
    resources, plants, caves = inputs()
    build_all(resources, plants, caves, WORLDS, CONFIG, tmp_path / "a.json", tmp_path / "a")
    turned = {world: items[::-1] for world, items in reversed(resources.items())}
    turned_plants = {world: {group: list(reversed(p)) for group, p in reversed(groups.items())} for world, groups in plants.items()}
    build_all(turned, turned_plants, {world: items[::-1] for world, items in reversed(caves.items())}, WORLDS[::-1], CONFIG, tmp_path / "b.json", tmp_path / "b")
    assert (tmp_path / "a.json").read_bytes() == (tmp_path / "b.json").read_bytes()
    for path in (tmp_path / "a").iterdir():
        assert path.read_bytes() == (tmp_path / "b" / path.name).read_bytes()


def test_plant_just_outside_the_map_is_left_out_with_a_warning(tmp_path, capsys):
    resources, plants, caves = inputs()
    plants["Terrain_016"]["Wheat"].append((400300.0, 1.0, 0.0))
    build_all(resources, plants, caves, WORLDS, CONFIG, tmp_path / "ids.json", tmp_path / "out")
    page = json.loads((tmp_path / "out" / "OlympusPlants.json").read_text(encoding="utf-8"))
    assert max(marker["x"] for marker in page["markers"]["Wheat"]) < 400000
    out = capsys.readouterr().out
    assert "::warning::Olympus: Wheat" in out and "400300" in out


def test_renamed_object_keeps_its_id_in_the_next_build(tmp_path):
    resources, plants, caves = inputs()
    build_all(resources, plants, caves, WORLDS, CONFIG, tmp_path / "ids.json", tmp_path / "out")
    before = (tmp_path / "out" / "Styx.json").read_bytes()
    for item in resources["Terrain_017"]:
        item["object"] = "Renamed" + item["object"]
    build_all(resources, plants, caves, WORLDS, CONFIG, tmp_path / "ids.json", tmp_path / "out")
    assert (tmp_path / "out" / "Styx.json").read_bytes() == before


@pytest.mark.parametrize("which", [0, 1, 2])
@pytest.mark.parametrize("empty", [True, False])
def test_missing_map_stops_before_anything_is_written(tmp_path, which, empty):
    data = inputs()
    if empty:
        data[which]["Terrain_017"] = type(data[which]["Terrain_017"])()
    else:
        del data[which]["Terrain_017"]
    with pytest.raises(ValueError, match="Styx"):
        build_all(*data, WORLDS, CONFIG, tmp_path / "ids.json", tmp_path / "out")
    assert list(tmp_path.iterdir()) == []
