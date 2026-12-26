import json

import pytest

from conftest import EXAMPLE_CONFIG

from map_plants_common import PLANT_GROUPS
from resource_objects import RESOURCE_CLASSES, group_of, load_config

CONFIG = load_config()
EXAMPLE = load_config(EXAMPLE_CONFIG)


def item(cls="BP_IcarusMetaSpawn_C", node=None):
    return {"object": "Thing7", "class": cls, "x": 0.0, "y": 0.0, "node": node, "spawn": None}


@pytest.mark.parametrize("cls, node, group", [
    ("BP_DeepOreDepositSpawn_C", None, "DOVs"),
    ("BP_Deep_Mining_Ore_Deposit_High_Yeild_C", None, "HighYieldDOVs"),
    ("BP_ExoticPlantSpawn_C", None, "RedSeeds"),
    ("BP_IcarusMetaSpawn_C", "MetaDeposit_Arctic", "Exotics"),
    ("BP_IcarusMetaSpawn_C", "MetaDeposit_Volcanic", "RedTrees"),
    ("BP_IcarusMetaSpawn_C", "MetaDeposit_Uranium", "Uranium"),
    ("BP_MetaDeposit_Uranium_C", None, None),
])
def test_group_of_each_kind(cls, node, group):
    assert group_of(item(cls, node), EXAMPLE) == group


@pytest.mark.parametrize("node", ["MetaDeposit_Jungle", None])
def test_unknown_node_stops(node):
    with pytest.raises(ValueError, match=f"Thing7.*{node}"):
        group_of(item(node=node), CONFIG)


def test_every_resource_class_is_covered():
    named = {group.get("class") for group in CONFIG["groups"].values()} | set(CONFIG["ignored_classes"])
    assert RESOURCE_CLASSES - named == {"BP_IcarusMetaSpawn_C"}


def test_every_plant_is_known():
    names = set(CONFIG["plants"]) | set(CONFIG["without_plants_on_big_maps"])
    for entry in CONFIG["maps"].values():
        names |= {removed["plant"] for removed in entry.get("without_plant_markers", [])}
        assert set(entry.get("texts", {})) <= set(CONFIG["groups"])
    assert names <= set(PLANT_GROUPS)


def test_missing_setting_stops(tmp_path):
    broken = json.loads(json.dumps(CONFIG))
    del broken["groups"]["Oil"]["icon"]
    path = tmp_path / "config.json"
    path.write_text(json.dumps(broken), encoding="utf-8")
    with pytest.raises(ValueError, match="Oil.*icon"):
        load_config(path)


@pytest.mark.parametrize("change, message", [
    (lambda config: config["groups"]["Caves"].update({"class": "BP_X_C"}), "Caves.*one of"),
    (lambda config: config["groups"]["Oil"].pop("class"), "Oil.*one of"),
    (lambda config: config["caves"].pop("ore_lists"), "caves.ore_lists"),
    (lambda config: config.pop("caves"), "caves"),
])
def test_cave_settings_are_checked(tmp_path, change, message):
    broken = json.loads(json.dumps(EXAMPLE))
    change(broken)
    path = tmp_path / "config.json"
    path.write_text(json.dumps(broken), encoding="utf-8")
    with pytest.raises(ValueError, match=message):
        load_config(path)


def test_underwater_nodes_have_an_ore_list():
    assert set(CONFIG["caves"]["underwater_nodes"]) <= set(CONFIG["caves"]["ore_lists"])
