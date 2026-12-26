import pytest

from resource_objects import read_resource_objects


def actor(name, spawn=None, node=None, root="Root"):
    properties = {"RootComponent": {"ObjectName": f"SceneComponent'World:PersistentLevel.{name}.{root}'"}}
    if spawn is not None:
        properties["Spawn_Identifier"] = {"Value": spawn}
    if node is not None:
        properties["Meta Node Handle"] = {"RowName": node}
    return {"Type": "UObject", "Name": name, "Properties": properties}


def component(outer, x=None, y=None, name="Root"):
    properties = {} if x is None else {"RelativeLocation": {"X": x, "Y": y, "Z": 5.0}}
    return {"Type": "SceneComponent", "Name": name, "Outer": outer, "Properties": properties}


def test_reads_position_node_and_spawn():
    exports = [actor("BP_IcarusMetaSpawn59", "OLY_I6_2", "MetaDeposit_Conifer"), component("BP_IcarusMetaSpawn59", 10.5, -20.0)]
    classes = [("BP_IcarusMetaSpawn59", "BP_IcarusMetaSpawn_C"), ("Root", "SceneComponent")]
    assert read_resource_objects(exports, classes) == [
        {"object": "BP_IcarusMetaSpawn59", "class": "BP_IcarusMetaSpawn_C", "x": 10.5, "y": -20.0,
         "node": "MetaDeposit_Conifer", "spawn": "OLY_I6_2"},
    ]


def test_component_is_found_by_its_own_actor():
    exports = [actor("B"), component("A", 1.0, 1.0), actor("A"), component("B", 2.0, 2.0)]
    classes = [("B", "BP_OilGeyser_C"), ("Root", None), ("A", "BP_OilGeyser_C"), ("Root", None)]
    found = read_resource_objects(exports, classes)
    assert [(item["object"], item["x"]) for item in found] == [("A", 1.0), ("B", 2.0)]
    assert found[0]["node"] is None and found[0]["spawn"] is None


def test_other_classes_are_left_out():
    assert read_resource_objects([actor("Tree")], [("Tree", "BP_Tree_C")]) == []


@pytest.mark.parametrize("exports", [
    [actor("BP_OilGeyser7"), component("BP_OilGeyser7")],
    [actor("BP_OilGeyser7"), component("Another", 1.0, 1.0)],
])
def test_actor_without_position_stops(exports):
    with pytest.raises(ValueError, match="BP_OilGeyser7"):
        read_resource_objects(exports, [("BP_OilGeyser7", "BP_OilGeyser_C"), ("Root", None)])


def test_header_and_export_must_have_the_same_length():
    with pytest.raises(ValueError, match="11 objects.*12"):
        read_resource_objects([{}] * 11, [("a", None)] * 12)


def test_header_and_export_must_have_the_same_order():
    exports = [actor("BP_OilGeyser7"), component("BP_OilGeyser7", 1.0, 1.0)]
    with pytest.raises(ValueError, match="BP_OilGeyser7.*BP_OilGeyser8"):
        read_resource_objects(exports, [("BP_OilGeyser8", "BP_OilGeyser_C"), ("Root", None)])
