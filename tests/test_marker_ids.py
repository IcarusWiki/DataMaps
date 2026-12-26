import pytest

from conftest import EXAMPLE_CONFIG

from marker_ids import add_group_ids, assign_ids, seed_ids
from resource_objects import load_config

CONFIG = load_config(EXAMPLE_CONFIG)


def item(name, group="DOVs", x=0.0, y=0.0, spawn=None):
    return {"object": name, "group": group, "x": x, "y": y, "spawn": spawn}


def marker(marker_id, x=0.0, y=0.0):
    return {"id": marker_id, "x": x, "y": y}


def test_known_object_keeps_its_id():
    known = {"ids": {"BP_DeepOreDepositSpawn_2": "DOV-1"}, "retired": []}
    assert assign_ids([item("BP_DeepOreDepositSpawn_2", x=99.0)], known, CONFIG) == known


def test_new_vein_gets_the_next_number():
    known = {"ids": {"A": "DOV-1", "B": "DOV-7", "T": "DOV-TestDeepOreDeposit3"}, "retired": ["DOV-9"]}
    result = assign_ids([item("New2"), item("New1"), item("Oil1", "Oil")], known, CONFIG)
    assert (result["ids"]["New1"], result["ids"]["New2"], result["ids"]["Oil1"]) == ("DOV-10", "DOV-11", "Oil-1")
    assert "New1" not in known["ids"]


def test_new_exotic_uses_its_spawn_name():
    result = assign_ids([item("Node8", "Exotics", spawn="ELY_I15_2")], {"ids": {}, "retired": []}, CONFIG)
    assert result["ids"] == {"Node8": "ELY_I15_2"}


def test_new_exotic_with_used_or_empty_name_gets_a_number():
    known = {"ids": {"Old": "Pro_L5"}, "retired": ["Pro_L6"]}
    items = [item("Old", "Exotics", spawn="Pro_L5"), item("A", "Exotics", spawn="Pro_L5"), item("B", "Exotics", spawn=""), item("C", "Exotics", spawn="Pro_L6"),
             item("D", "Exotics", spawn="Pro_L7"), item("E", "RedTrees", spawn="Pro_L7")]
    ids = assign_ids(items, known, CONFIG)["ids"]
    assert [ids[name] for name in "ABCDE"] == ["Exotic-1", "Exotic-2", "Exotic-3", "Pro_L7", "RedTree-1"]


def test_renamed_object_at_the_same_place_keeps_the_id():
    known = {"ids": {"Old": "DOV-3"}, "retired": []}
    previous = {"DOVs": [marker("DOV-3", 100.12, 5.0)], "Oil": [marker("Oil-1", 100.12, 5.0)]}
    result = assign_ids([item("New", x=100.1234, y=5.0)], known, CONFIG, previous)
    assert result["ids"] == {"New": "DOV-3"}


def test_id_of_an_object_that_still_exists_is_not_taken_over():
    known = {"ids": {"Old": "DOV-3"}, "retired": []}
    result = assign_ids([item("New"), item("Old")], known, CONFIG, {"DOVs": [marker("DOV-3")]})
    assert result["ids"] == {"New": "DOV-4", "Old": "DOV-3"}


def test_other_kind_of_resource_at_the_same_place_gets_its_own_id():
    known = {"ids": {"Old": "DOV-3"}, "retired": []}
    result = assign_ids([item("New", "Oil")], known, CONFIG, {"DOVs": [marker("DOV-3")]})
    assert result["ids"] == {"New": "Oil-1", "Old": "DOV-3"}


def test_renamed_and_moved_exotic_keeps_its_spawn_name():
    known = {"ids": {"Old": "OLY_L13"}, "retired": []}
    result = assign_ids([item("New", "Exotics", 900.0, spawn="OLY_L13")], known, CONFIG, {"Exotics": [marker("OLY_L13")]})
    assert result["ids"] == {"New": "OLY_L13"}


def test_removed_object_keeps_its_entry():
    known = {"ids": {"Gone": "DOV-3"}, "retired": []}
    result = assign_ids([item("New")], known, CONFIG)
    assert result["ids"] == {"Gone": "DOV-3", "New": "DOV-4"}


def test_seed_prefers_the_exact_position():
    items = [item("A", "Exotics", 0.0, 0.0), item("B", "Exotics", 60.0, 0.0)]
    markers = {"Exotics": [marker("OLY_I8_2", 60.4, 0.0), marker("OLY_I8", 0.3, 0.0)]}
    assert seed_ids(items, markers, CONFIG) == ({"ids": {"A": "OLY_I8", "B": "OLY_I8_2"}, "retired": []}, [])


def test_seed_matches_a_moved_exotic_by_spawn_name():
    items = [item("A", "Exotics", 300.0, 0.0, spawn="ELY_I15"), item("B", "Exotics", 310.0, 0.0, spawn="ELY_X")]
    entry, left = seed_ids(items, {"Exotics": [marker("ELY_I15", 0.0, 0.0)]}, CONFIG)
    assert entry["ids"]["A"] == "ELY_I15" and left == []
    assert entry["ids"]["B"] == "ELY_X"


def test_seed_matches_a_slightly_moved_vein_of_the_same_group_only():
    items = [item("A", x=150.0), item("B", "Oil", x=10.0)]
    entry, left = seed_ids(items, {"DOVs": [marker("DOV-5")], "Oil": [marker("Oil-9", 900.0)]}, CONFIG)
    assert entry["ids"] == {"A": "DOV-5", "B": "Oil-10"} and left == ["Oil-9"]


def test_seed_retires_wiki_ids_without_object():
    entry, left = seed_ids([item("A", x=5000.0)], {"DOVs": [marker("DOV-33")], "Animals": [marker("A-1")]}, CONFIG)
    assert entry == {"ids": {"A": "DOV-34"}, "retired": ["DOV-33"]} and left == ["DOV-33"]


def cave(name, x=0.0, color="Red"):
    return {**item(f"{color}/{name}", "Caves", x), "id_prefix": f"{color[0]}-"}


def test_new_cave_gets_the_next_number_of_its_color():
    known = {"ids": {"Red/A": "R-7", "Blue/A": "B-9"}, "retired": []}
    ids = assign_ids([cave("A"), cave("New"), cave("New", color="Blue"), cave("New", color="Green")], known, CONFIG)["ids"]
    assert (ids["Red/New"], ids["Blue/New"], ids["Green/New"]) == ("R-8", "B-10", "G-1")


def test_moved_cave_keeps_its_id():
    known = {"ids": {"Red/A": "R-7"}, "retired": []}
    assert assign_ids([cave("A", x=900.0)], known, CONFIG, {"Caves": [marker("R-7")]}) == known


def test_renamed_cave_at_the_same_place_keeps_its_id():
    known = {"ids": {"Red/A": "R-7"}, "retired": []}
    assert assign_ids([cave("B", x=5.0)], known, CONFIG, {"Caves": [marker("R-7", 5.0)]})["ids"] == {"Red/B": "R-7"}


def test_adding_a_group_keeps_all_other_ids():
    known = {"ids": {"Vein": "DOV-4"}, "retired": ["DOV-1"]}
    result, left = add_group_ids(known, [cave("A", 5.0), cave("B", 900.0)], [marker("R-3", 5.03), marker("B-6", 5000.0)], "Caves", CONFIG)
    assert result == {"ids": {"Red/A": "R-3", "Red/B": "R-4", "Vein": "DOV-4"}, "retired": ["B-6", "DOV-1"]}
    assert left == ["B-6"]
    assert known == {"ids": {"Vein": "DOV-4"}, "retired": ["DOV-1"]}


def test_adding_a_group_twice_stops():
    known, _ = add_group_ids({"ids": {}, "retired": []}, [cave("A")], [marker("R-3")], "Caves", CONFIG)
    with pytest.raises(ValueError, match="Red/A"):
        add_group_ids(known, [cave("A")], [marker("R-3")], "Caves", CONFIG)


def test_added_id_that_another_group_has_stops():
    with pytest.raises(ValueError, match="R-3"):
        add_group_ids({"ids": {"Vein": "R-3"}, "retired": []}, [cave("A")], [marker("R-3")], "Caves", CONFIG)
