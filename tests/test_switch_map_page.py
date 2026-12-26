import copy

from conftest import EXAMPLE_CONFIG

from resource_objects import load_config
from switch_map_page import old_group_names, switch_page

TITLE = "Map:Styx/Data"
VEIN = {"name": "Deep Ore Veins", "size": [30, 30], "icon": "Icon deep-mining.png"}
CAVE = {"name": "Caves", "size": [40, 40], "icon": "Icon caves.png"}


def marker(marker_id, x=0.0, y=0.0, **more):
    return {"x": x, "y": y, "id": marker_id, "name": marker_id, "description": "Text.", "article": "Page", **more}


def live_page(groups=None, markers=None):
    return {
        "$schema": "s", "crs": {"order": "xy"}, "backgrounds": [{"name": "Styx"}], "settings": {"enableSearch": True},
        "groups": groups or {"Caves": CAVE, "DOVs": VEIN},
        "markers": markers or {"Caves": [marker("Y-1")], "DOVs": [marker("DOV-1"), marker("DOV-2", 5.0)]},
    }


def data_page(groups=None, markers=None):
    return {"groups": groups or {"DOVs": VEIN}, "markers": markers or {"DOVs": [marker("DOV-1"), marker("DOV-2", 5.0)]}}


def test_page_keeps_everything_else():
    live = live_page()
    before = copy.deepcopy(live)
    page, _ = switch_page(live, data_page(), TITLE, {})
    assert live == before
    assert list(page)[:2] == ["$schema", "include"] and page["include"] == [TITLE]
    for key in ("crs", "backgrounds", "settings"):
        assert page[key] == before[key]
    assert page["groups"] == {"Caves": CAVE} and page["markers"] == {"Caves": [marker("Y-1")]}


def test_report_of_a_clean_switch():
    _, report = switch_page(live_page(), data_page(), TITLE, {})
    assert report == {"removed": {"DOVs": 2}, "not_in_data": {}, "changed": {}, "moved": {}}


def test_other_includes_stay():
    page, _ = switch_page({**live_page(), "include": ["Map:Shared"]}, data_page(), TITLE, {})
    assert page["include"] == ["Map:Shared", TITLE]


def test_group_changed_by_an_editor_stays():
    live = live_page(groups={"Caves": CAVE, "DOVs": {**VEIN, "icon": "My icon.png"}})
    page, _ = switch_page(live, data_page(), TITLE, {})
    assert page["groups"]["DOVs"] == {"icon": "My icon.png"} and "DOVs" not in page["markers"]


def test_same_icon_and_size_in_other_spelling_are_equal():
    live = live_page(groups={"Caves": CAVE, "DOVs": {**VEIN, "icon": "icon_deep-mining.png", "size": 30}})
    assert "DOVs" not in switch_page(live, data_page(), TITLE, {})[0]["groups"]


def test_renamed_group_is_removed():
    group = {"name": "Kiwifruit", "size": [40, 40], "icon": "K.png"}
    live = live_page({"Kiwi": group}, {"Kiwi": [marker("Kiwi-1")]})
    page, report = switch_page(live, data_page({"Kiwifruit": group}, {"Kiwifruit": [marker("Kiwi-1")]}), TITLE, {"Kiwi": "Kiwifruit"})
    assert page["groups"] == {} and page["markers"] == {} and report["removed"] == {"Kiwi": 1}


def test_old_group_names_come_from_the_config():
    names = old_group_names(load_config(EXAMPLE_CONFIG))
    assert names["Kiwi"] == "Kiwifruit" and names["Beans"] == "Soy_Bean" and "Wheat" not in names


def test_marker_without_counterpart_is_reported():
    live = live_page(markers={"DOVs": [marker("DOV-1"), marker("DOV-33", 900.0)]})
    _, report = switch_page(live, data_page(), TITLE, {})
    assert report["not_in_data"] == {"DOVs": ["DOV-33 (900.0, 0.0)"]}


def test_moved_marker_with_the_same_id_is_reported_as_moved():
    live = live_page(markers={"DOVs": [marker("DOV-1", 109.0)]})
    _, report = switch_page(live, data_page(), TITLE, {})
    assert report["not_in_data"] == {} and report["moved"] == {"DOVs": ["DOV-1 by 109 units"]}


def test_every_other_field_of_a_marker_is_reported():
    live = live_page(markers={"DOVs": [marker("DOV-1", image="Mine.png", icon="Own.png")]})
    changed = switch_page(live, data_page(), TITLE, {})[1]["changed"]["DOVs"]
    assert changed == {"image: Mine.png -> (none)": ["DOV-1"], "icon: Own.png -> (none)": ["DOV-1"]}


def test_changed_resource_id_is_reported():
    live = live_page(markers={"DOVs": [marker("My vein", name="DOV-1"), marker("DOV-2", 5.0)]})
    assert switch_page(live, data_page(), TITLE, {})[1]["changed"] == {"DOVs": {"id: My vein -> DOV-1": ["My vein"]}}


def test_marker_added_next_to_a_generated_one_is_reported():
    for stable in (True, False):
        live = live_page(markers={"DOVs": [marker("Mine", 60.0), marker("DOV-1"), marker("DOV-2", 5.0)]})
        _, report = switch_page(live, data_page(), TITLE, {}, stable_ids=stable)
        assert report["not_in_data"] == {"DOVs": ["Mine (60.0, 0.0)"]}


def test_hand_made_markers_are_listed_first():
    text = "Amount of Wheat: 2"
    rows = [marker(f"Wheat-{n}", 9000.0 * n, description=text) for n in range(1, 30)] + [marker("Best farm", 5e5, description="Look here")]
    data = data_page({"Wheat": {}}, {"Wheat": [marker("Wheat-1", -9000.0, description=text)]})
    _, report = switch_page(live_page({"Wheat": {}}, {"Wheat": rows}), data, TITLE, {}, stable_ids=False)
    assert report["not_in_data"]["Wheat"][0].startswith("Best farm") and len(report["not_in_data"]["Wheat"]) == 30


def test_plant_far_away_with_the_same_number_is_another_marker():
    live = live_page(markers={"DOVs": [marker("DOV-1", 109.0)]})
    _, report = switch_page(live, data_page(), TITLE, {}, stable_ids=False)
    assert report["not_in_data"] == {"DOVs": ["DOV-1 (109.0, 0.0)"]}


def test_marker_at_the_same_place_with_another_id_has_a_counterpart():
    """Plant IDs are only numbers in a row; the position counts."""
    live = live_page(markers={"DOVs": [marker("Wheat-77", 60.0, name="DOV-2")]})
    _, report = switch_page(live, data_page(), TITLE, {}, stable_ids=False)
    assert report["not_in_data"] == {} and report["changed"] == {}


def test_changed_text_is_reported_once_with_its_markers():
    live = live_page(markers={"DOVs": [marker("DOV-1", article="Old page"), marker("DOV-2", 5.0, article="Old page")]})
    _, report = switch_page(live, data_page(), TITLE, {})
    assert report["changed"] == {"DOVs": {"article: Old page -> Page": ["DOV-1", "DOV-2"]}}


def test_other_plant_amount_is_no_text_change():
    live = live_page(markers={"DOVs": [marker("DOV-1", description="Amount of Tea: 3")]})
    data = data_page(markers={"DOVs": [marker("DOV-1", description="Amount of Tea: 4")]})
    assert switch_page(live, data, TITLE, {})[1]["changed"] == {}


def test_running_twice_changes_nothing():
    live = live_page(groups={"Caves": CAVE, "DOVs": {**VEIN, "icon": "My icon.png"}})
    once, _ = switch_page(live, data_page(), TITLE, {})
    twice, report = switch_page(once, data_page(), TITLE, {})
    assert twice == once and report == {"removed": {}, "not_in_data": {}, "changed": {}, "moved": {}}
