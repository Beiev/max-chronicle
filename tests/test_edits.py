"""What the operator writes in the Atlas: corrections, links drawn by hand, taking them back, and the way of a decision."""

from __future__ import annotations

import pytest
from starlette.testclient import TestClient

from max_chronicle import atlas, curation, edits, service
from max_chronicle.agent_surface import get_items, index_view
from max_chronicle.brief import build_brief
from max_chronicle.mcp_server import build_server
from max_chronicle.memory import task_context, task_states
from max_chronicle.recall import query_memory
from max_chronicle.store import config_from_manifest, open_connection

BASE = "http://127.0.0.1:8093"


@pytest.fixture(autouse=True)
def offline(monkeypatch):
    monkeypatch.setenv("CHRONICLE_FEATURE_EVENT_EMBEDDINGS", "0")
    monkeypatch.setattr("max_chronicle.embeddings.embed_text", lambda *args, **kwargs: None)


def _record(manifest, text: str, **fields) -> dict:
    return service.record_event(manifest, {"agent": "agent-a", "domain": "global", "project": "demo",
                                           "category": "decision", "text": text, **fields}, append_compat=False)


def _event(stored: dict) -> str:
    return f"event:{stored['id']}"


def _facts(manifest) -> dict[str, tuple[str, str]]:
    with open_connection(config_from_manifest(manifest)) as connection:
        return {row[0]: (row[1], f"event:{row[2]}") for row in connection.execute(
            "SELECT slot_key, value_key, event_id FROM current_facts")}


def _brief(manifest) -> str:
    return build_brief(manifest, project="demo")["text"]


def _steps(manifest, identifier: str) -> list[dict]:
    return (atlas.item_payload(manifest, identifier).get("path") or {"steps": []})["steps"]


def test_a_correction_is_a_new_record_in_the_place_of_the_old(loaded_manifest) -> None:
    old = _record(loaded_manifest, "Keep seven daily copies", why="Disk space", task_id="backup")
    done = edits.take(loaded_manifest, {"action": "correct", "target": _event(old), "text": "Keep nine daily copies",
                                        "why": "A week was too short"})
    new, before = (get_items(loaded_manifest, [one])["items"][0] for one in (done["record"], _event(old)))
    assert (new["agent"], new["category"], new["project"], new["task_id"], new["why"]) == (
        "operator", "decision", "demo", "backup", "A week was too short")
    assert before["text"] == "Keep seven daily copies" and before["replaced_by"] == done["record"]
    assert "nine daily" in _brief(loaded_manifest) and "seven daily" not in _brief(loaded_manifest)
    assert index_view(query_memory(loaded_manifest, query="daily copies"))["results"][0]["id"] == done["record"]


def test_a_correction_takes_the_fact_over_even_when_its_value_stays(loaded_manifest) -> None:
    fact = {"slot": "backup.daily", "value": "7", "kind": "decision"}
    old = _record(loaded_manifest, "Keep seven copies", fact=fact)
    same = edits.take(loaded_manifest, {"action": "correct", "target": _event(old), "text": "Keep seven daily copies"})
    assert _facts(loaded_manifest) == {"backup.daily": ("7", same["record"])}
    assert "backup.daily = 7" in _brief(loaded_manifest)
    changed = edits.take(loaded_manifest, {"action": "correct", "target": same["record"], "text": "Keep nine", "value": "9"})
    assert _facts(loaded_manifest) == {"backup.daily": ("9", changed["record"])}


def test_a_correction_taken_back_gives_the_record_and_its_fact_back(loaded_manifest) -> None:
    old = _record(loaded_manifest, "Keep seven copies", fact={"slot": "backup.daily", "value": "7", "kind": "decision"})
    before = _brief(loaded_manifest)
    done = edits.take(loaded_manifest, {"action": "correct", "target": _event(old), "text": "Keep nine", "value": "9"})
    back = edits.take(loaded_manifest, {"action": "withdraw", "target": done["record"]})
    assert back["record"] == _event(old)
    assert _facts(loaded_manifest) == {"backup.daily": ("7", _event(old))}
    assert _brief(loaded_manifest) == before
    assert get_items(loaded_manifest, [done["record"]])["missing"] == [done["record"]]
    assert "replaced_by" not in get_items(loaded_manifest, [_event(old)])["items"][0]
    found = index_view(query_memory(loaded_manifest, query="keep copies"))["results"]
    assert [hit["id"] for hit in found] == [_event(old)]
    # The slot can be written again as if nothing had happened.
    _record(loaded_manifest, "Keep five", fact={"slot": "backup.daily", "value": "5", "kind": "decision", "supersedes": old["fact_id"]})
    assert _facts(loaded_manifest)["backup.daily"][0] == "5"


def test_a_correction_is_not_taken_back_over_what_came_after(loaded_manifest) -> None:
    old = _record(loaded_manifest, "Keep seven copies", fact={"slot": "backup.daily", "value": "7", "kind": "decision"})
    done = edits.take(loaded_manifest, {"action": "correct", "target": _event(old), "text": "Keep nine", "value": "9"})
    with open_connection(config_from_manifest(loaded_manifest)) as connection:
        current = connection.execute("SELECT id FROM current_facts").fetchone()[0]
    _record(loaded_manifest, "Keep five", fact={"slot": "backup.daily", "value": "5", "kind": "decision", "supersedes": current})
    with pytest.raises(PermissionError, match="newer value"):
        edits.take(loaded_manifest, {"action": "withdraw", "target": done["record"]})
    assert _facts(loaded_manifest)["backup.daily"][0] == "5"
    assert get_items(loaded_manifest, [done["record"]])["items"]  # nothing was hidden on the way
    with pytest.raises(PermissionError, match="not a correction"):
        edits.take(loaded_manifest, {"action": "withdraw", "target": _event(old)})


def test_a_corrected_checkpoint_keeps_the_task_where_it_stood(loaded_manifest) -> None:
    checkpoint = {"goal": "Ship", "next_steps": ["Tag it"], "status": "blocked"}
    old = _record(loaded_manifest, "Waits for the review", task_id="ship", checkpoint=checkpoint)
    done = edits.take(loaded_manifest, {"action": "correct", "target": _event(old), "text": "Waits for the second review"})
    config = config_from_manifest(loaded_manifest)
    with open_connection(config) as connection:
        task = task_states(connection, config.identities, project="demo")[0]
    assert (task["state"], task["next_steps"], f"event:{task['event_id']}") == ("blocked", ["Tag it"], done["record"])
    context = task_context(loaded_manifest, domain=None, project="demo", task_id="ship")
    assert context["checkpoint"]["text"] == "Waits for the second review" and "replaced_by" not in context["checkpoint"]


@pytest.mark.parametrize(("fields", "error"), [
    ({"text": "  "}, ValueError), ({"text": 7}, ValueError), ({"text": "x" * (edits.TEXT_CHARS + 1)}, ValueError),
    ({"text": "x", "why": "y" * 2001}, ValueError), ({"text": "x", "target": "note:abc"}, ValueError),
    ({"text": "x", "target": "event:nothing"}, LookupError),
])
def test_a_malformed_correction_is_refused(loaded_manifest, fields, error) -> None:
    old = _record(loaded_manifest, "Stands")
    with pytest.raises(error):
        edits.take(loaded_manifest, {"action": "correct", "target": _event(old)} | fields)
    assert "replaced_by" not in get_items(loaded_manifest, [_event(old)])["items"][0]


def test_only_what_holds_is_corrected_and_the_same_words_change_nothing(loaded_manifest) -> None:
    old = _record(loaded_manifest, "First")
    assert edits.take(loaded_manifest, {"action": "correct", "target": _event(old), "text": " First "})["status"] == "unchanged"
    done = edits.take(loaded_manifest, {"action": "correct", "target": _event(old), "text": "Second"})
    with pytest.raises(PermissionError, match=done["record"]):
        edits.take(loaded_manifest, {"action": "correct", "target": _event(old), "text": "Third"})


def test_a_correction_retried_is_made_once(loaded_manifest) -> None:
    old = _record(loaded_manifest, "First")
    fields = {"action": "correct", "target": _event(old), "text": "Second", "request_id": "fix-1"}
    done = edits.take(loaded_manifest, fields)
    again = edits.take(loaded_manifest, fields)
    assert again["record"] == done["record"] and again["replayed"]
    with pytest.raises(PermissionError):  # another request finds the record replaced
        edits.take(loaded_manifest, fields | {"request_id": "fix-2"})
    assert len(_steps(loaded_manifest, done["record"])) == 2


def test_a_mark_keeps_its_reason(loaded_manifest) -> None:
    old = _record(loaded_manifest, "Stands")
    done = edits.take(loaded_manifest, {"action": "stale", "target": _event(old), "why": "The office moved"})
    assert service.fetch_event(config_from_manifest(loaded_manifest), event_id=done["event_id"])["why"] == "The office moved"


def test_a_link_drawn_by_hand_joins_the_way_and_is_taken_back(loaded_manifest) -> None:
    reason, decision = _record(loaded_manifest, "The disk is full"), _record(loaded_manifest, "Keep fewer copies")
    fields = {"target": _event(decision), "of": _event(reason), "relation": "because_of"}
    assert _steps(loaded_manifest, _event(decision)) == []
    edits.take(loaded_manifest, {"action": "link", **fields})
    steps = _steps(loaded_manifest, _event(decision))
    assert [(step["text"], step["ties"]) for step in steps] == [
        ("The disk is full", []), ("Keep fewer copies", [{"relation": "because_of", "to": _event(reason)}])]
    assert get_items(loaded_manifest, [_event(reason)])["items"][0]["links"]["led_to"][0]["id"] == _event(decision)
    assert edits.take(loaded_manifest, {"action": "link", **fields})["status"] == "unchanged"
    edits.take(loaded_manifest, {"action": "unlink", **fields})
    assert _steps(loaded_manifest, _event(decision)) == []
    assert edits.take(loaded_manifest, {"action": "unlink", **fields})["status"] == "unchanged"


def test_a_replacement_drawn_by_hand_puts_the_old_record_out_of_date(loaded_manifest) -> None:
    old, new = _record(loaded_manifest, "Render on the cluster"), _record(loaded_manifest, "Render at home")
    fields = {"target": _event(new), "of": _event(old), "relation": "replaces"}
    edits.take(loaded_manifest, {"action": "link", **fields})
    assert "cluster" not in _brief(loaded_manifest)
    assert get_items(loaded_manifest, [_event(old)])["items"][0]["replaced_by"] == _event(new)
    edits.take(loaded_manifest, {"action": "unlink", **fields})
    assert "cluster" in _brief(loaded_manifest)


def test_links_that_make_no_sense_are_refused(loaded_manifest) -> None:
    held = _record(loaded_manifest, "Staging", fact={"slot": "deploy.target", "value": "staging", "kind": "decision"})
    new = _record(loaded_manifest, "Production")

    def link(target, of, relation="because_of"):
        return edits.take(loaded_manifest, {"action": "link", "target": target, "of": of, "relation": relation})

    with pytest.raises(ValueError, match="written after"):
        link(_event(held), _event(new))
    with pytest.raises(PermissionError, match="deploy.target"):
        link(_event(new), _event(held), "replaces")
    with pytest.raises(ValueError, match="itself"):
        link(_event(new), _event(new))
    with pytest.raises(ValueError, match="relation"):
        link(_event(new), _event(held), "resembles")
    with pytest.raises(LookupError):
        link(_event(new), "note:nothing")


def test_only_the_atlas_draws_links(loaded_manifest) -> None:
    old, new = _record(loaded_manifest, "Old"), _record(loaded_manifest, "New")
    _record(loaded_manifest, "I link them", category="curation",
            curation={"action": "link", "target": _event(new), "of": _event(old), "relation": "replaces"})
    with open_connection(config_from_manifest(loaded_manifest)) as connection:
        assert curation.marks(connection).drawn == {}


def test_the_way_of_a_decision_is_told_oldest_first_from_any_step(loaded_manifest) -> None:
    incident = _record(loaded_manifest, "The export ran late", recorded_at="2026-06-12T08:00:00Z")
    first = _record(loaded_manifest, "Keep 30 copies", because_of=[incident["id"]], recorded_at="2026-06-14T08:00:00Z")
    finding = _record(loaded_manifest, "30 copies fill the disk", recorded_at="2026-09-03T08:00:00Z")
    second = _record(loaded_manifest, "Keep 7 copies", because_of=[finding["id"]], replaces=[first["id"]],
                     recorded_at="2026-09-05T08:00:00Z")
    live = _record(loaded_manifest, "It is live", because_of=[second["id"]], recorded_at="2026-09-09T08:00:00Z")

    steps = _steps(loaded_manifest, _event(second))
    assert [step["id"] for step in steps] == [_event(one) for one in (incident, first, finding, second, live)]
    assert {tie["relation"]: tie["to"] for tie in steps[3]["ties"]} == {
        "replaces": _event(first), "because_of": _event(finding)}
    assert steps[1]["replaced_by"] == _event(second) and "replaced_by" not in steps[3]
    # From the last step the whole way back is there too.
    assert [step["id"] for step in _steps(loaded_manifest, _event(live))] == [step["id"] for step in steps]


def test_a_way_too_long_says_it_goes_on(loaded_manifest) -> None:
    root = _record(loaded_manifest, "Root")
    for number in range(30):
        _record(loaded_manifest, f"Branch {number}", because_of=[root["id"]])
    way = atlas.item_payload(loaded_manifest, _event(root))["path"]
    assert len(way["steps"]) == 24 and way["cut"] is True


def test_the_page_corrects_through_the_server_and_only_from_itself(chronicle_sandbox, loaded_manifest) -> None:
    old = _record(loaded_manifest, "Keep seven", fact={"slot": "backup.daily", "value": "7", "kind": "decision"})
    with TestClient(build_server(manifest_path=chronicle_sandbox.manifest_path, profile="chronicler").streamable_http_app(),
                    base_url=BASE) as client:
        token = client.get("/ui/api/atlas").json()["actions"]["token"]
        headers = {"origin": BASE, "content-type": "application/json", "x-chronicle-token": token}
        body = {"action": "correct", "target": _event(old), "text": "Keep nine", "value": "9"}
        assert client.post("/ui/api/atlas/action", json=body, headers=headers | {"origin": "http://evil.example"}).status_code == 403
        assert client.post("/ui/api/atlas/action", json=body, headers=headers | {"x-chronicle-token": "no"}).status_code == 403
        assert _facts(loaded_manifest)["backup.daily"][0] == "7"
        answer = client.post("/ui/api/atlas/action", json=body, headers=headers)
        assert answer.status_code == 200
        item = client.get("/ui/api/item", params={"id": answer.json()["record"]}).json()
        assert item["holds"] == {"slot": "backup.daily", "value": "9"} and item["correction"] == {"of": _event(old)}
        assert client.post("/ui/api/atlas/action", json={"action": "correct", "target": _event(old), "text": "x"},
                           headers=headers).status_code == 409


def test_a_fact_of_another_scope_is_named_with_its_scope(loaded_manifest) -> None:
    held = _record(loaded_manifest, "Staging", task_id="deploy", fact={"slot": "deploy.target", "value": "staging", "kind": "decision"})
    fact = {"slot": "deploy.target", "value": "production", "kind": "decision", "supersedes": held["fact_id"]}
    with pytest.raises(ValueError, match="belongs to domain global, project demo, task_id deploy"):
        _record(loaded_manifest, "Production", fact=fact)
    new = _record(loaded_manifest, "Production", task_id="deploy", fact=fact)
    with pytest.raises(ValueError, match=f"that is {new['fact_id']} now"):
        _record(loaded_manifest, "Staging again", task_id="deploy", fact=fact | {"value": "staging"})
