import json

import pytest

from conftest import EXAMPLE_CONFIG

from caves import (
    cave_items, cave_templates_of, cave_text, entrance_position, load_cave_partials, load_ore_lists, read_caves, read_template,
)
from map_plants_common import WorldConfig
from resource_objects import load_config

PREFAB = "BP_CavePrefab_C"


def actor(name, template="CAVE_LC_MED_006"):
    properties = {"RootComponent": {"ObjectName": f"SceneComponent'World:PersistentLevel.{name}.Root'"}}
    if template:
        properties["PrefabAsset"] = {"ObjectPath": f"/Game/Prefabs/Cave/{template}"}
    return {"Name": name, "Properties": properties}


def root(outer, **properties):
    return {"Name": "Root", "Outer": outer, "Properties": properties}


def vector(x, y, z):
    return {"X": x, "Y": y, "Z": z}


def level(*exports):
    return list(exports), [(export["Name"], None if "Outer" in export else PREFAB) for export in exports]


def test_reads_a_cave():
    exports, classes = level(
        actor("BP_CavePrefab100_2"),
        root("BP_Other", RelativeLocation=vector(9.0, 9.0, 9.0)),
        root("BP_CavePrefab100_2", RelativeLocation=vector(1.0, 2.0, 3.0), RelativeRotation={"Pitch": 4.0, "Yaw": 5.0, "Roll": 6.0},
             RelativeScale3D=vector(1.0, 1.5, 1.0)),
    )
    assert read_caves(exports, classes, "T019_Developer_Red") == [{
        "object": "T019_Developer_Red/BP_CavePrefab100_2", "template": "CAVE_LC_MED_006",
        "location": [1.0, 2.0, 3.0], "rotation": [4.0, 5.0, 6.0], "scale": [1.0, 1.5, 1.0],
    }]


def test_missing_rotation_and_scale():
    exports, classes = level(actor("Cave"), root("Cave", RelativeLocation=vector(1.0, 2.0, 3.0)))
    [cave] = read_caves(exports, classes, "Level")
    assert (cave["rotation"], cave["scale"]) == ([0.0, 0.0, 0.0], [1.0, 1.0, 1.0])


def test_other_classes_are_left_out():
    assert read_caves([actor("Tree")], [("Tree", "BP_Tree_C")], "Level") == []


def test_same_name_in_two_levels():
    exports, classes = level(actor("BP_CavePrefab_C_0"), root("BP_CavePrefab_C_0", RelativeLocation=vector(1.0, 2.0, 3.0)))
    found = [read_caves(exports, classes, f"T016_Developer_{color}")[0]["object"] for color in ("Blue", "Red")]
    assert found == ["T016_Developer_Blue/BP_CavePrefab_C_0", "T016_Developer_Red/BP_CavePrefab_C_0"]


@pytest.mark.parametrize("exports", [
    [actor("Cave7"), root("Cave7")],
    [actor("Cave7", template=None), root("Cave7", RelativeLocation=vector(1.0, 2.0, 3.0))],
])
def test_cave_without_position_or_template_stops(exports):
    with pytest.raises(ValueError, match="Cave7"):
        read_caves(*level(*exports), "Level")


def test_header_and_export_must_match():
    with pytest.raises(ValueError, match="1 objects.*2"):
        read_caves([actor("A")], [("A", PREFAB), ("B", None)], "Level")
    with pytest.raises(ValueError, match="A.*B"):
        read_caves([actor("A")], [("B", PREFAB)], "Level")


def foliage(name, count):
    return {"FoliageType": {"AssetPathName": f"/Game/BP/{name}.{name}"}, "Instances": [{}] * count}


def spawn(name, low, high):
    return {"Key": f"BlueprintGeneratedClass'/Game/BP/AI/{name}.{name}_C'", "Value": {"MinSpawnNumber": low, "MaxSpawnNumber": high}}


def test_reads_a_template():
    assert read_template({"Properties": {
        "Entrances": [{"Transform": {"Translation": vector(1.0, 2.0, 3.0)}}],
        "DeepMiningOreDeposit": [{}, {}],
        "CaveActorSpawnMap": [spawn("BP_BatNest", 0, 1), spawn("BP_CRE_CaveWorm", 4, 10)],
        "Foliage": [
            foliage("BPHV_Foilage_Elysium_Tundra_Caves", 80), foliage("BPHV_Foilage_Underwater", 24),
            foliage("FT_CF_HangingFern_01", 7), foliage("BPHV_Foilage_Elysium_Tundra_Caves", 5),
        ],
    }}) == {
        "entrance": [1.0, 2.0, 3.0], "worms": [4, 10], "deep_ores": 2,
        "nodes": {"BPHV_Foilage_Elysium_Tundra_Caves": 85, "BPHV_Foilage_Underwater": 24},
    }


def test_empty_template():
    assert read_template({}) == {"entrance": None, "worms": [0, 0], "deep_ores": 0, "nodes": {}}


SETTINGS = load_config(EXAMPLE_CONFIG)["caves"]
ORE_LISTS = {
    "Prometheus_Volcanic_Caves": {
        "Metal": 25, "Coal": 10, "Copper": 5, "Gold": 20, "Bauxite": 20, "Platinum": 15, "Titanium": 15},
    "Prometheus_Grasslands_Caves": {"Metal": 1},
    "Elysium_Tundra_Caves": {"Copper": 3, "Metal": 1},
    "Underwater": {"Limestone": 25},
}
VOLCANIC, GRASS = "BPHV_Foilage_Pro_Volcanic_Cave_2", "BPHV_Foilage_Pro_Grasslands_Cave_2"
TUNDRA, UNDERWATER = "BPHV_Foilage_Elysium_Tundra_Caves", "BPHV_Foilage_Underwater"


def template(nodes, worms=(4, 10), deep_ores=2):
    return {"entrance": [0.0, 0.0, 0.0], "worms": list(worms), "deep_ores": deep_ores, "nodes": nodes}


@pytest.mark.parametrize("rotation, scale, expected", [
    ([0, 0, 0], [1, 1, 1], (1100, 2050)),
    ([0, 90, 0], [1, 1, 1], (950, 2100)),
    ([90, 0, 0], [1, 1, 1], (1000, 2050)),
    ([0, 0, 90], [1, 1, 1], (1100, 2000)),
    ([0, 0, 0], [2, 1, 1], (1200, 2050)),
])
def test_entrance_position(rotation, scale, expected):
    cave = {"location": [1000, 2000, 0], "rotation": rotation, "scale": scale}
    assert entrance_position(cave, {"entrance": [100, 50, 0]}) == pytest.approx(expected)


def test_height_of_the_entrance_counts_in_a_tilted_cave():
    cave = {"location": [0, 0, 0], "rotation": [90, 0, 0], "scale": [1, 1, 1]}
    assert entrance_position(cave, {"entrance": [0, 0, 10]}) == pytest.approx((-10, 0))
    cave["rotation"] = [0, 0, 90]
    assert entrance_position(cave, {"entrance": [0, 0, 10]}) == pytest.approx((0, 10))


def test_text_of_a_cave():
    assert cave_text(template({VOLCANIC: 87}), ORE_LISTS, SETTINGS) == (
        "<ul><li>Ore nodes: 87</li><li>Worms: 4-10</li><li>Deep ores: 2</li><li>Chance per node: iron 23%, gold 18%, "
        "aluminium 18%, platinum 14%, titanium 14%, coal 9%, copper 5%</li></ul>"
    )


@pytest.mark.parametrize("worms, shown", [((0, 0), "none"), ((1, 1), "1"), ((0, 2), "0-2")])
def test_worms(worms, shown):
    assert f"<li>Worms: {shown}</li>" in cave_text(template({VOLCANIC: 1}, worms), ORE_LISTS, SETTINGS)


def test_underwater_nodes():
    assert cave_text(template({UNDERWATER: 24, TUNDRA: 85}), ORE_LISTS, SETTINGS) == (
        "<ul><li>Ore nodes: 85</li><li>Worms: 4-10</li><li>Deep ores: 2</li><li>Chance per node: copper 75%, iron 25%</li>"
        "<li>Underwater nodes: 24 (limestone 100%)</li></ul>"
    )


@pytest.mark.parametrize("node, lists", [("BPHV_New", ORE_LISTS), (VOLCANIC, {}), (VOLCANIC, {"Prometheus_Volcanic_Caves": {}})])
def test_unknown_type_or_list_leaves_out_the_chances(node, lists):
    text = cave_text(template({node: 7}), lists, SETTINGS)
    assert text == "<ul><li>Ore nodes: 7</li><li>Worms: 4-10</li><li>Deep ores: 2</li></ul>"


def test_one_unknown_type_among_others_leaves_out_the_chances():
    assert "Chance" not in cave_text(template({VOLCANIC: 5, "BPHV_New": 7}), ORE_LISTS, SETTINGS)


def test_underwater_nodes_without_list():
    assert "<li>Underwater nodes: 24</li>" in cave_text(template({UNDERWATER: 24}), {}, SETTINGS)


def test_small_and_zero_weights():
    lists = {"Prometheus_Volcanic_Caves": {"Metal": 999, "Lithium": 1, "Gold": 0}}
    assert "Chance per node: iron 100%, lithium under 1%</li>" in cave_text(template({VOLCANIC: 1}), lists, SETTINGS)


def test_two_lists_in_one_cave():
    text = cave_text(template({GRASS: 10, TUNDRA: 30}), ORE_LISTS, SETTINGS)  # 10 iron, and 30 with 3/4 copper
    assert "<li>Ore nodes: 40</li>" in text and "Chance per node: copper 56%, iron 44%</li>" in text


def test_ore_lists_of_the_game(tmp_path):
    def key(name):
        return f'(RowName="{name}",DataTableName="D_VoxelSetupData")'

    path = tmp_path / "InGameFiles" / "World" / "D_VoxelDistributionRegion.json"
    path.parent.mkdir(parents=True)
    weights = {key("Metal_Dense"): 5, key("Ruby_Ore_Normal"): 1, key("Metal_Normal"): 20}
    path.write_text(json.dumps({"Rows": [{"Name": "Caves", "VoxelDistribution": weights}, {"Name": "Empty"}]}), encoding="utf-8")
    assert load_ore_lists(tmp_path) == {"Caves": {"Metal": 25, "Ruby": 1}, "Empty": {}}


LEVELS = ("T017_Developer_Red", "T017_Developer_Blue")
STYX = WorldConfig("Terrain_017", "Styx", (-9.0, -9.0, 9.0, 9.0), (
    "/Game/Maps/Styx/T017_Main", *(f"/Game/Maps/Styx/Sublevels/Developer/{level}" for level in LEVELS)))
CONFIG = {**load_config(EXAMPLE_CONFIG), "maps": {"Styx": {"world": "Terrain_017", "resources": True}}}


def cave(level, name="Cave_0", template="CAVE_A"):
    return {"object": f"{level}/{name}", "template": template, "location": [1.0, 2.0, 3.0], "rotation": [0.0] * 3, "scale": [1.0] * 3}


def items(levels, templates, ore_lists=ORE_LISTS):
    return cave_items({"Terrain_017": levels}, templates, [STYX], ore_lists, CONFIG)


def test_cave_items():
    found = items({LEVELS[0]: [cave(LEVELS[0])], LEVELS[1]: [cave(LEVELS[1])]}, {"CAVE_A": template({VOLCANIC: 87})})
    red, blue = found["Terrain_017"]
    assert (red["id_prefix"], blue["id_prefix"]) == ("R-", "B-")
    assert red == {
        "object": "T017_Developer_Red/Cave_0", "group": "Caves", "x": 1.0, "y": 2.0, "spawn": None, "id_prefix": "R-",
        "text": cave_text(template({VOLCANIC: 87}), ORE_LISTS, SETTINGS),
    }


def test_missing_level_stops():
    with pytest.raises(ValueError, match="Styx.*T017_Developer_Blue"):
        items({LEVELS[0]: [cave(LEVELS[0])]}, {"CAVE_A": template({})})


def test_level_without_caves_is_fine():
    assert len(items({LEVELS[0]: [cave(LEVELS[0])], LEVELS[1]: []}, {"CAVE_A": template({VOLCANIC: 1})})["Terrain_017"]) == 1


@pytest.mark.parametrize("templates, message", [
    ({}, "T017_Developer_Red/Cave_0.*CAVE_A"),
    ({"CAVE_A": {**template({}), "entrance": None}}, "T017_Developer_Red/Cave_0.*CAVE_A.*entrance"),
])
def test_missing_template_or_entrance_stops(templates, message):
    with pytest.raises(ValueError, match=message):
        items({LEVELS[0]: [cave(LEVELS[0])], LEVELS[1]: []}, templates)


def test_unused_template_without_entrance_is_fine():
    templates = {"CAVE_A": template({VOLCANIC: 1}), "CAVE_B": {**template({}), "entrance": None}}
    assert len(items({LEVELS[0]: [cave(LEVELS[0])], LEVELS[1]: []}, templates)["Terrain_017"]) == 1


def test_unknown_node_type_gives_one_warning(capsys):
    caves = [cave(LEVELS[0], f"Cave_{n}") for n in range(3)]
    items({LEVELS[0]: caves, LEVELS[1]: []}, {"CAVE_A": template({"BPHV_New": 7, VOLCANIC: 1})})
    out = capsys.readouterr().out
    assert out.count("::warning::") == 1 and "BPHV_New" in out and "config.json" in out


def test_missing_ore_list_gives_a_warning(capsys):
    items({LEVELS[0]: [cave(LEVELS[0])], LEVELS[1]: []}, {"CAVE_A": template({VOLCANIC: 1})}, {})
    out = capsys.readouterr().out
    assert VOLCANIC in out and "Prometheus_Volcanic_Caves" in out


def write_partial(folder, pak, worlds, templates):
    (folder / f"caves-{pak}.json").write_text(json.dumps({"worlds": worlds, "templates": templates}), encoding="utf-8")


def test_partials_are_combined(tmp_path):
    write_partial(tmp_path, "s26", {"Terrain_017": {LEVELS[0]: [1]}}, {})
    write_partial(tmp_path, "s27", {"Terrain_017": {LEVELS[1]: []}}, {})
    write_partial(tmp_path, "s33", {}, {"CAVE_A": {}})
    assert load_cave_partials(tmp_path) == ({"Terrain_017": {LEVELS[0]: [1], LEVELS[1]: []}}, {"CAVE_A": {}})


@pytest.mark.parametrize("worlds, templates, message", [
    ({"Terrain_017": {LEVELS[0]: []}}, {}, LEVELS[0]), ({}, {"CAVE_A": {}}, "CAVE_A"),
])
def test_two_paks_with_the_same_part_stop(tmp_path, worlds, templates, message):
    for pak in ("s26", "s27"):
        write_partial(tmp_path, pak, worlds, templates)
    with pytest.raises(ValueError, match=message):
        load_cave_partials(tmp_path)


def test_renamed_worms_or_nodes_stop():
    levels = {LEVELS[0]: [cave(LEVELS[0]), cave(LEVELS[0], "Cave_1", "CAVE_B")], LEVELS[1]: []}
    with pytest.raises(ValueError, match="worms"):
        items(levels, {"CAVE_A": template({VOLCANIC: 1}, (0, 0)), "CAVE_B": template({VOLCANIC: 1}, (0, 0))})
    with pytest.raises(ValueError, match="ore nodes"):
        items(levels, {"CAVE_A": template({}), "CAVE_B": template({})})


def test_single_cave_type_without_nodes_gives_a_warning(capsys):
    levels = {LEVELS[0]: [cave(LEVELS[0]), cave(LEVELS[0], "Cave_1", "CAVE_B")], LEVELS[1]: []}
    items(levels, {"CAVE_A": template({VOLCANIC: 1}), "CAVE_B": template({}, (0, 0))})
    out = capsys.readouterr().out
    assert out.count("::warning::") == 1 and "CAVE_B" in out and "CAVE_A" not in out


@pytest.mark.parametrize("odd", [
    [{"Properties": {"Entrances": [{}]}}], [{"Properties": {"Foliage": [{"FoliageType": None}]}}], [],
])
def test_odd_template_stops_only_if_a_cave_uses_it(odd):
    good = [{"Properties": {
        "Entrances": [{"Transform": {"Translation": vector(1.0, 2.0, 3.0)}}],
        "CaveActorSpawnMap": [spawn("BP_CRE_CaveWorm", 1, 2)], "Foliage": [foliage(VOLCANIC, 1)],
    }}]
    templates = cave_templates_of({"CAVE_A": good, "CAVE_ODD": odd})
    levels = {LEVELS[0]: [cave(LEVELS[0])], LEVELS[1]: []}
    assert len(items(levels, templates)["Terrain_017"]) == 1
    levels[LEVELS[1]] = [cave(LEVELS[1], template="CAVE_ODD")]
    with pytest.raises(ValueError, match="T017_Developer_Blue/Cave_0.*CAVE_ODD.*could not be read"):
        items(levels, templates)


def test_id_letter_comes_from_the_color():
    level = "T017_Developer_Red_2"
    world = WorldConfig("Terrain_017", "Styx", STYX.bounds, (f"/Game/Maps/Styx/Sublevels/Developer/{level}",))
    [found] = cave_items({"Terrain_017": {level: [cave(level)]}}, {"CAVE_A": template({VOLCANIC: 1})}, [world], ORE_LISTS, CONFIG)["Terrain_017"]
    assert found["id_prefix"] == "R-"


def test_level_without_color_stops():
    level = "T017_Caves"
    with pytest.raises(ValueError, match="T017_Caves"):
        cave_items({"Terrain_017": {level: [cave(level)]}}, {"CAVE_A": template({VOLCANIC: 1})},
                   [WorldConfig("Terrain_017", "Styx", STYX.bounds, ())], ORE_LISTS, CONFIG)
