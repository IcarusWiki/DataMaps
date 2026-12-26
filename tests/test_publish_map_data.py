import io
import json
import urllib.error

import pytest

import wiki_api
from conftest import EXAMPLE_CONFIG
from publish_map_data import account_name, find_problems, pages, publish
from resource_objects import load_config
from wiki_api import WikiClient, WikiError, WikiReader

BOT = "IcarusWikiGit"
TITLE = "Map:Styx/Data"


def data(**groups):
    """data(DOVs=3) has the markers DOVs-1 to DOVs-3."""
    return {
        "$fragment": True,
        "groups": {name: {"name": name} for name in groups},
        "markers": {name: [{"id": f"{name}-{n}", "x": n, "y": 0} for n in range(1, count + 1)] for name, count in groups.items()},
    }


def live(content, user=BOT, revid=7):
    return {"text": json.dumps(content), "user": user, "revid": revid, "timestamp": "2026-12-26T00:00:00Z"}


def problems(new, old=None, map_page=None, allow=False):
    return find_problems(TITLE, new, old, map_page or live({"markers": {}}, "Editor"), allow)


@pytest.mark.parametrize("before, after, stops", [
    (100, 95, False),  # exactly 5%
    (100, 94, True),
    (21, 19, False),  # 9.5%, but only 2 markers
    (21, 18, True),
    (1, 0, True),  # the group disappears
    (100, 150, False),
])
def test_loss_limit(before, after, stops):
    new = data(DOVs=after, Oil=5) if after else data(Oil=5)
    found = problems(new, live(data(DOVs=before, Oil=5)))
    assert bool(found) == stops
    if stops:
        assert all(part in found[0] for part in (TITLE, "DOVs", str(before), str(after)))


@pytest.mark.parametrize("change", [{"id": "New-{n}"}, {"x": 90000}])
def test_same_number_of_other_markers_stops(change):
    """Lost IDs break links, and far moves mean the positions were read wrongly."""
    new = data(DOVs=100)
    for marker in new["markers"]["DOVs"][:6]:
        marker.update({key: value.format(n=marker["x"]) if key == "id" else value for key, value in change.items()})
    found = problems(new, live(data(DOVs=100)))
    assert len(found) == 1 and "DOVs" in found[0] and "6" in found[0]
    assert problems(new, live(data(DOVs=100)), allow=True) == []


def test_plant_ids_and_positions_may_change():
    new = data(Tea=100)
    for marker in new["markers"]["Tea"]:
        marker["id"] = f"Tea-{101 - marker['x']}"
    assert find_problems("Map:Styx/Plants/Data", new, live(data(Tea=100)), live({"markers": {}}), False) == []


def test_allow_large_change_skips_only_the_loss_limit():
    own = live({"include": [TITLE], "markers": {"Mine": [{"id": "DOVs-1", "x": 0, "y": 0}]}}, "Editor")
    assert problems(data(DOVs=1), live(data(DOVs=100)), allow=True) == []
    assert len(problems(data(DOVs=1), live(data(DOVs=100)), own, allow=True)) == 1


def test_bot_password_name():
    assert account_name("IcarusWikiGit@pipeline") == "IcarusWikiGit"
    assert account_name("") is None


def test_id_used_on_the_map_page():
    own = {"include": ["Map:Styx/Data"], "markers": {"Mine": [{"id": "DOVs-2", "x": 0, "y": 0}, {"id": "own", "x": 0, "y": 0}]}}
    found = problems(data(DOVs=3), None, live(own, "Editor"))
    assert len(found) == 1 and "DOVs-2" in found[0] and "own" not in found[0].split()


def test_own_marker_in_a_generated_group_with_a_used_id():
    own = {"include": ["Map:Styx/Data"], "markers": {"Caves": [{"id": "Caves-3", "x": 5, "y": 5}, {"id": "Mine", "x": 0, "y": 0}]}}
    found = problems(data(Caves=3), None, live(own, "Editor"))
    assert len(found) == 1 and "Caves-3" in found[0] and "Mine" not in found[0]


def test_markers_without_id_on_the_map_page_are_fine():
    own = {"include": ["Map:Styx/Data"], "markers": {"Mine": [{"x": 0, "y": 0}]}}
    assert problems(data(DOVs=3), None, live(own, "Editor")) == []


def test_map_page_without_include_is_not_compared():
    assert problems(data(DOVs=3), None, live(data(DOVs=3), "Editor")) == []


def test_page_over_3_5_mb_stops():
    new = data(DOVs=1)
    new["markers"]["DOVs"][0]["description"] = "ä" * 1_800_000  # 3.6 MB in UTF-8
    found = problems(new, allow=True)
    assert len(found) == 1 and "3.6 MB" in found[0]


class FakeWiki:
    def __init__(self, wiki, fail_at=None):
        self.wiki, self.fail_at, self.log = wiki, fail_at, []

    def login(self):
        self.log.append("login")
        return BOT

    def page(self, title, user=None):
        return self.wiki.get((title, user) if user else title)

    def save(self, title, text, summary, base):
        if self.fail_at == len(self.saved()):
            raise WikiError("connection lost")
        self.log.append(("save", title, base))
        self.wiki[title] = live(json.loads(text), revid=(base or 0) + 1)

    def embedders(self, title):
        return ["Wheat", title.removeprefix("Map:").removesuffix("/Plants")]

    def purge(self, titles):
        self.log.append(("purge", list(titles)))

    def saved(self):
        return [entry[1] for entry in self.log if entry[0] == "save"]


@pytest.fixture
def site(tmp_path):
    targets = pages(load_config(EXAMPLE_CONFIG), tmp_path)
    for path, _, _ in targets:
        path.write_text(json.dumps(data(DOVs=3)), encoding="utf-8")
    wiki = {map_title: live({"markers": {}}, "Editor") for _, _, map_title in targets}
    return targets, wiki


def run(client, targets, **options):
    return publish(client, targets, "test", **{"dry_run": False, "allow_large_change": False, "bot": BOT, **options})


def test_pages():
    found = {(path.name, title, map_title) for path, title, map_title in pages(load_config(EXAMPLE_CONFIG))}
    assert len(found) == 11
    assert ("Olympus.json", "Map:Olympus/Data", "Map:Olympus") in found
    assert ("ArcwoodPlants.json", "Map:Arcwood/Plants/Data", "Map:Arcwood/Plants") in found


def test_new_page_is_created(site):
    client = FakeWiki(site[1])
    assert run(client, site[0]) == 0
    assert len(client.saved()) == 11 and ("save", "Map:Styx/Data", None) in client.log


def test_one_problem_saves_nothing(site, capsys):
    targets, wiki = site
    wiki[targets[-1][1]] = live(data(DOVs=100))
    client = FakeWiki(wiki)
    assert run(client, targets) == 1
    assert client.saved() == [] and not any(entry[0] == "purge" for entry in client.log)
    assert "::error::" in capsys.readouterr().out


@pytest.mark.parametrize("edited", [json.dumps(data(DOVs=100, Mine=5)), json.dumps(data()), "{broken"])
def test_edit_by_a_person_is_overwritten(site, capsys, edited):
    """Also if the person added markers: removing those isn't a loss."""
    targets, wiki = site
    wiki["Map:Styx/Data"] = {**live({}, "Pat Example", revid=9), "text": edited}
    wiki["Map:Styx/Data", BOT] = live(data(DOVs=3), revid=7)
    client = FakeWiki(wiki)
    assert run(client, targets) == 0
    assert ("save", "Map:Styx/Data", 9) in client.log and json.loads(wiki["Map:Styx/Data"]["text"]) == data(DOVs=3)
    warning = next(line for line in capsys.readouterr().out.splitlines() if line.startswith("::warning::"))
    assert "Map:Styx/Data" in warning and "Pat Example" in warning


def test_loss_is_still_found_after_an_edit_by_a_person(site):
    targets, wiki = site
    wiki["Map:Styx/Data"] = live(data(DOVs=3), "Pat", revid=9)
    wiki["Map:Styx/Data", BOT] = live(data(DOVs=100), revid=7)
    client = FakeWiki(wiki)
    assert run(client, targets) == 1 and client.saved() == []


def test_page_that_only_people_edited_is_overwritten(site):
    targets, wiki = site
    wiki["Map:Styx/Data"] = live(data(DOVs=100), "Pat", revid=9)
    client = FakeWiki(wiki)
    assert run(client, targets) == 0 and ("save", "Map:Styx/Data", 9) in client.log


def test_bot_name_with_underscore_is_the_same_account(site, capsys):
    targets, wiki = site
    wiki["Map:Styx/Data"] = live(data(DOVs=3), "Icarus Bot")
    assert run(FakeWiki(wiki), targets, dry_run=True, bot="Icarus_Bot") == 0
    assert "::warning::" not in capsys.readouterr().out


def test_missing_map_page_stops(site):
    targets, wiki = site
    del wiki["Map:Styx"]
    client = FakeWiki(wiki)
    assert run(client, targets) == 1 and client.saved() == []


def test_same_data_in_other_formatting_is_not_saved(site):
    targets, wiki = site
    wiki["Map:Styx/Data"] = {**live({}), "text": json.dumps(data(DOVs=3), indent="\t")}
    client = FakeWiki(wiki)
    assert run(client, targets) == 0 and "Map:Styx/Data" not in client.saved() and len(client.saved()) == 10


def test_changed_page_is_saved_on_top_of_the_checked_revision(site):
    targets, wiki = site
    wiki["Map:Styx/Data"] = live(data(DOVs=2), revid=42)
    client = FakeWiki(wiki)
    run(client, targets)
    assert ("save", "Map:Styx/Data", 42) in client.log


def test_second_run_after_a_crash(site):
    targets, wiki = site
    first = FakeWiki(wiki, fail_at=2)
    with pytest.raises(WikiError):
        run(first, targets)
    second = FakeWiki(wiki)
    assert run(second, targets) == 0
    assert len(first.saved()) == 2 and len(second.saved()) == 9
    assert {map_title for _, _, map_title in targets} <= set(second.log[-2][1])


def test_articles_that_embed_a_map_are_purged_after_the_maps(site):
    targets, wiki = site
    client = FakeWiki(wiki)
    run(client, targets)
    maps, articles = client.log[-2][1], client.log[-1][1]
    assert maps == [map_title for _, _, map_title in targets]
    assert articles.count("Wheat") == 1 and "Styx" in articles and not set(articles) & set(maps)


def test_dry_run_neither_logs_in_nor_saves(site):
    client = FakeWiki(site[1])
    assert run(client, site[0], dry_run=True) == 0
    assert client.log == []


class FakeOpener:
    def __init__(self, *answers):
        self.answers, self.requests = list(answers), []

    def open(self, request, timeout):
        self.requests.append(request)
        answer = self.answers.pop(0)
        if isinstance(answer, Exception):
            raise answer
        return io.BytesIO(json.dumps(answer).encode())


@pytest.fixture
def waits(monkeypatch):
    waited = []
    monkeypatch.setattr(wiki_api.time, "sleep", lambda seconds: waited.append(seconds))
    return waited


def too_many(retry_after):
    return urllib.error.HTTPError("url", 429, "Too many", {"Retry-After": retry_after}, None)


def test_429_waits_for_retry_after(waits):
    reader = WikiReader()
    reader.opener = FakeOpener(too_many("17"), {"ok": 1})
    assert reader.request(action="query") == {"ok": 1}
    assert 17.0 in waits


def test_429_gives_up_after_some_tries(waits):
    reader = WikiReader()
    reader.opener = FakeOpener(*[too_many("1")] * 10)
    with pytest.raises(WikiError, match="429"):
        reader.request(action="query")
    assert len(reader.opener.requests) == wiki_api.RATE_LIMIT_TRIES


def test_missing_page_is_none(waits):
    reader = WikiReader()
    reader.opener = FakeOpener({"query": {"pages": [{"title": "X", "missing": True}]}})
    assert reader.page("X") is None


def test_last_version_by_one_user(waits):
    revision = {"slots": {"main": {"content": "{}"}}, "revid": 3, "user": "Bot", "timestamp": "t"}
    reader = WikiReader()
    reader.opener = FakeOpener({"query": {"pages": [{"revisions": [revision]}]}}, {"query": {"pages": [{"title": "X"}]}})
    assert reader.page("X", user="Bot")["revid"] == 3
    assert "rvuser=Bot" in reader.opener.requests[0].full_url
    assert reader.page("X", user="Bot") is None


def test_save_never_overwrites_an_edit_made_in_between(waits):
    client = WikiClient("a@b", "secret")
    client.token = "T"
    client.opener = FakeOpener({"edit": {"result": "Success"}}, {"edit": {"result": "Success"}}, {"edit": {"result": "Failure"}})
    client.save("P", "text", "s", 42)
    client.save("P", "text", "s", None)
    first, second = (request.data.decode() for request in client.opener.requests)
    assert "baserevid=42" in first and "nocreate=1" in first and "assert=bot" in first
    assert "createonly=1" in second and "baserevid" not in second
    with pytest.raises(WikiError, match="P"):
        client.save("P", "text", "s", 42)


def test_purge_repeats_pages_the_wiki_skipped(waits):
    client = WikiClient("a@b", "secret")
    client.opener = FakeOpener(
        {"purge": [{"title": "A", "purged": True}, {"title": "B"}]}, {"purge": [{"title": "B", "purged": True}]},
    )
    client.purge(["A", "B"])
    assert len(client.opener.requests) == 2 and "titles=B&" in client.opener.requests[1].data.decode() + "&"
    assert max(waits) >= 60


def test_purge_that_never_works_is_an_error(waits):
    client = WikiClient("a@b", "secret")
    client.opener = FakeOpener(*[{"purge": [{"title": "B"}]}] * 9)
    with pytest.raises(WikiError, match="B"):
        client.purge(["B"])


def test_account_without_bot_right_stops(waits):
    client = WikiClient("a@b", "secret")
    client.opener = FakeOpener(
        {"query": {"tokens": {"logintoken": "L"}}}, {"login": {"result": "Success"}},
        {"query": {"userinfo": {"name": "a", "rights": ["edit"]}, "tokens": {"csrftoken": "T"}}},
    )
    with pytest.raises(WikiError, match="bot"):
        client.login()
