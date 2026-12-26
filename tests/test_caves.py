import pytest

from caves import read_caves, read_template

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
