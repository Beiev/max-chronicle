"""Links between records: naming them, what a replaced record looks like everywhere, and the chain back to the reasons."""

from __future__ import annotations

import asyncio
import json
import sys

import pytest

from max_chronicle import cli, curation, links, service
from max_chronicle.agent_surface import get_items, index_view, task_view
from max_chronicle.brief import build_brief
from max_chronicle.db import connect
from max_chronicle.mcp_server import build_server
from max_chronicle.memory import request_hash, task_context
from max_chronicle.recall import query_memory
from max_chronicle.store import config_from_manifest, open_connection, prepare_database
from max_chronicle.viewer import item_page


@pytest.fixture(autouse=True)
def offline(monkeypatch):
    monkeypatch.setenv("CHRONICLE_FEATURE_EVENT_EMBEDDINGS", "0")
    monkeypatch.setattr("max_chronicle.embeddings.embed_text", lambda *args, **kwargs: None)


def _record(manifest, text: str, **fields) -> dict:
    return service.record_event(manifest, {"agent": "agent-a", "domain": "global", "project": "demo",
                                           "category": "decision", "text": text, **fields},
                                dedupe=True, append_compat=False)


def _item(manifest, identifier: str, **options) -> dict:
    return get_items(manifest, [identifier], **options)["items"][0]


def _ids(lines: list[dict] | None) -> list[str]:
    return [line["id"] for line in lines or []]


def _rows(manifest) -> list[tuple]:
    with open_connection(config_from_manifest(manifest)) as connection:
        return [tuple(row) for row in connection.execute(
            "SELECT from_event_id, relation, to_target FROM event_links ORDER BY 1, 2, 3")]


def test_a_record_keeps_what_it_rests_on_and_the_reason_shows_what_came_of_it(loaded_manifest) -> None:
    finding = _record(loaded_manifest, "The cache misses on every restart", category="finding")
    decision = _record(loaded_manifest, "Warm the cache at start", because_of=[f"event:{finding['id']}"])

    assert _ids(_item(loaded_manifest, decision["id"])["links"]["because_of"]) == [f"event:{finding['id']}"]
    back = _item(loaded_manifest, finding["id"])
    assert _ids(back["links"]["led_to"]) == [f"event:{decision['id']}"]
    assert back["links"]["led_to"][0]["text"] == "Warm the cache at start" and "replaced_by" not in back
    assert "because_of" not in _item(loaded_manifest, decision["id"])  # told once, as a link


def test_an_id_may_be_bare_short_or_a_fact(loaded_manifest) -> None:
    held = _record(loaded_manifest, "Deploy to staging first",
                   fact={"slot": "deploy.target", "value": "staging", "kind": "decision"})
    other = _record(loaded_manifest, "Staging has no backups")
    named = _record(loaded_manifest, "Back staging up nightly",
                    because_of=[f"fact:{held['fact_id']}", other["id"][:8], other["id"], f" EVENT:{other['id']} "])

    assert _rows(loaded_manifest) == [(named["id"], "because_of", f"event:{other['id']}"),
                                      (named["id"], "because_of", f"fact:{held['fact_id']}")]
    lines = {line["id"]: line for line in _item(loaded_manifest, named["id"])["links"]["because_of"]}
    assert lines[f"event:{held['id']}"]["fact"] == "deploy.target"  # a fact is the event that set it
    assert _ids(_item(loaded_manifest, f"fact:{held['fact_id']}")["links"]["led_to"]) == [f"event:{named['id']}"]


@pytest.mark.parametrize(("fields", "said"), [
    ({"because_of": ["event:00000000-0000-0000-0000-000000000000"]}, "names no record"),
    ({"because_of": ["the cache decision"]}, "names no record"),
    ({"replaces": ["note:0123456789abcdef"]}, "names no record"),
    ({"because_of": [""]}, "list of record ids"),
    ({"because_of": "event:x"}, "list of record ids"),
    ({"because_of": ["x"] * 11}, "at most 10"),
])
def test_a_link_to_nothing_writes_nothing(loaded_manifest, fields, said) -> None:
    with pytest.raises(ValueError, match=said):
        _record(loaded_manifest, "Rests on nothing", **fields)
    assert query_memory(loaded_manifest, query="Rests on nothing")["results"] == []


def test_an_ambiguous_beginning_is_refused(loaded_manifest) -> None:
    _record(loaded_manifest, "One", id="abcdef12-0000-0000-0000-000000000001")
    _record(loaded_manifest, "Two", id="abcdef12-0000-0000-0000-000000000002")
    with pytest.raises(ValueError, match="more than one id"):
        _record(loaded_manifest, "Which", because_of=["abcdef12"])


def test_a_replaced_decision_says_so_everywhere(loaded_manifest) -> None:
    old = _record(loaded_manifest, "Render nightly on the shared cluster", task_id="render")
    new = _record(loaded_manifest, "Render nightly on the local cluster", task_id="render", replaces=[old["id"]])
    by = f"event:{new['id']}"

    hits = index_view(query_memory(loaded_manifest, query="render nightly on the shared cluster"))["results"]
    assert [hit["id"] for hit in hits] == [by, f"event:{old['id']}"]  # below its replacement, whose words fit worse
    assert hits[1]["replaced_by"] == by and "replaced_by" not in hits[0]

    text = build_brief(loaded_manifest, project="demo")["text"]
    assert "local cluster" in text and "shared cluster" not in text

    changes = task_view(task_context(loaded_manifest, domain=None, project="demo", task_id="render"))["changes"]
    assert {change["event_id"]: change.get("replaced_by") for change in changes} == {old["id"]: by, new["id"]: None}

    assert _item(loaded_manifest, old["id"])["replaced_by"] == by
    assert "what holds instead" in item_page(loaded_manifest, f"event:{old['id']}")
    assert "Replaced</td>" in item_page(loaded_manifest, by)


def test_a_replacement_replaced_leads_to_the_record_that_holds(loaded_manifest) -> None:
    first = _record(loaded_manifest, "Budget is 100")
    second = _record(loaded_manifest, "Budget is 200", replaces=[first["id"]])
    third = _record(loaded_manifest, "Budget is 300", replaces=[second["id"]])
    assert _item(loaded_manifest, first["id"])["replaced_by"] == f"event:{third['id']}"
    assert _item(loaded_manifest, second["id"])["replaced_by"] == f"event:{third['id']}"


def test_a_withdrawn_replacement_gives_the_old_record_back(loaded_manifest) -> None:
    old = _record(loaded_manifest, "Keep the archive for a year")
    new = _record(loaded_manifest, "Keep the archive for a week", replaces=[old["id"]])
    curation.apply_action(loaded_manifest, action="stale", target=f"event:{new['id']}")
    assert "replaced_by" not in _item(loaded_manifest, old["id"])
    curation.apply_action(loaded_manifest, action="fresh", target=f"event:{new['id']}")
    assert _item(loaded_manifest, old["id"])["replaced_by"] == f"event:{new['id']}"
    service.guard_event(loaded_manifest, event_id=new["id"], verdict="local_only", reason="wrong", apply=True)
    assert "replaced_by" not in _item(loaded_manifest, old["id"])
    assert "links" not in _item(loaded_manifest, old["id"])  # a quarantined neighbour is not shown either


def test_an_event_that_holds_a_current_fact_is_not_replaced_beside_it(loaded_manifest) -> None:
    held = _record(loaded_manifest, "Deploy to staging",
                   fact={"slot": "deploy.target", "value": "staging", "kind": "decision"})
    with pytest.raises(ValueError, match=f"fact.supersedes={held['fact_id']}"):
        _record(loaded_manifest, "Deploy to production", replaces=[held["id"]])
    assert query_memory(loaded_manifest, query="deploy to production")["results"][0]["event_id"] == held["id"]
    with pytest.raises(ValueError, match="fact.supersedes instead|replaced with fact.supersedes"):
        _record(loaded_manifest, "Deploy to production", replaces=[f"fact:{held['fact_id']}"])

    new = _record(loaded_manifest, "Deploy to production", replaces=[held["id"]],
                  fact={"slot": "deploy.target", "value": "production", "kind": "decision", "supersedes": held["fact_id"]})
    assert _item(loaded_manifest, held["id"])["replaced_by"] == f"event:{new['id']}"


def test_a_replaced_fact_is_a_link_nobody_had_to_name(loaded_manifest) -> None:
    old = _record(loaded_manifest, "Staging it is", fact={"slot": "deploy.target", "value": "staging", "kind": "decision"})
    new = _record(loaded_manifest, "Production it is",
                  fact={"slot": "deploy.target", "value": "production", "kind": "decision", "supersedes": old["fact_id"]})
    assert _item(loaded_manifest, new["id"])["links"]["replaces"][0] | {"when": "", "agent": ""} == {
        "id": f"event:{old['id']}", "when": "", "agent": "", "text": "Staging it is", "fact": "deploy.target"}
    assert _ids(_item(loaded_manifest, old["id"])["links"]["replaced_by"]) == [f"event:{new['id']}"]
    assert _rows(loaded_manifest) == []


def test_an_id_in_the_words_is_a_mention_from_both_ends(loaded_manifest) -> None:
    first = _record(loaded_manifest, "The first count was 12")
    short = _record(loaded_manifest, f"Correction to event {first['id'][:8]}: it was 13")
    whole = _record(loaded_manifest, "Counted again", why=f"see event {first['id']}")
    step = _record(loaded_manifest, "Handoff", task_id="count",
                   checkpoint={"goal": "Count", "next_steps": [f"recheck {first['id'][:8]}"]})
    _record(loaded_manifest, f"Built commit {'0' * 8} and /blobs/{first['id'][:8]}")
    assert _ids(_item(loaded_manifest, short["id"])["links"]["mentions"]) == [f"event:{first['id']}"]
    assert _ids(_item(loaded_manifest, first["id"])["links"]["mentioned_by"]) == [
        f"event:{record['id']}" for record in (short, whole, step)]
    named = _record(loaded_manifest, f"Corrects {first['id'][:8]} in part", because_of=[first["id"]])
    assert set(_item(loaded_manifest, named["id"])["links"]) == {"because_of"}  # named and mentioned: told once


def test_the_operators_marks_are_not_mentions(loaded_manifest) -> None:
    record = _record(loaded_manifest, "Pinned")
    curation.apply_action(loaded_manifest, action="pin", target=f"event:{record['id']}")
    assert "links" not in _item(loaded_manifest, record["id"])


def test_a_pin_on_a_replaced_record_stays_and_says_so(loaded_manifest) -> None:
    old = _record(loaded_manifest, "Ship on Friday")
    curation.apply_action(loaded_manifest, action="pin", target=f"event:{old['id']}")
    new = _record(loaded_manifest, "Ship on Monday", replaces=[old["id"]])
    text = build_brief(loaded_manifest, project="demo")["text"]
    assert f"Ship on Friday (event {old['id']}, replaced by event:{new['id']})" in text


def test_the_chain_goes_back_to_the_reasons_and_forward_to_the_results(loaded_manifest) -> None:
    incident = _record(loaded_manifest, "The disk filled up", category="incident")
    first = _record(loaded_manifest, "Rotate logs weekly", because_of=[incident["id"]])
    second = _record(loaded_manifest, "Rotate logs daily", replaces=[first["id"]])
    done = _record(loaded_manifest, "Rotation is live", category="milestone", because_of=[second["id"]])

    why = _item(loaded_manifest, done["id"], trace="why")
    assert "links" not in why and why["trace"]["direction"] == "why"
    assert [(line["depth"], line["relation"], line["id"]) for line in why["trace"]["chain"]] == [
        (1, "because_of", f"event:{second['id']}"), (2, "replaces", f"event:{first['id']}"),
        (3, "because_of", f"event:{incident['id']}")]
    effect = _item(loaded_manifest, incident["id"], trace="effect")["trace"]["chain"]
    assert [(line["depth"], line["relation"]) for line in effect] == [(1, "led_to"), (2, "replaced_by"), (3, "led_to")]
    assert effect[0]["replaced_by"] == f"event:{second['id']}"
    with pytest.raises(ValueError, match="why or effect"):
        get_items(loaded_manifest, [done["id"]], trace="because")


def test_a_chain_is_bounded_and_says_so(loaded_manifest) -> None:
    root = _record(loaded_manifest, "Root")
    for number in range(links.TRACE_NODES + 5):
        _record(loaded_manifest, f"Branch {number}", because_of=[root["id"]])
    effect = _item(loaded_manifest, root["id"], trace="effect")["trace"]
    assert len(effect["chain"]) == links.TRACE_NODES and effect["cut"] is True
    near = _item(loaded_manifest, root["id"])["links"]
    assert len(near["led_to"]) == links.AROUND_LIMIT
    assert near["more"] == {"led_to": links.TRACE_NODES + 5 - links.AROUND_LIMIT}


def test_the_same_words_resting_on_another_record_are_another_record(loaded_manifest) -> None:
    a, b = _record(loaded_manifest, "Reason a"), _record(loaded_manifest, "Reason b")
    first = _record(loaded_manifest, "Go", because_of=[a["id"]])
    again = _record(loaded_manifest, "Go", because_of=[a["id"][:8]], agent="agent-b")
    other = _record(loaded_manifest, "Go", because_of=[b["id"]])
    assert again["id"] == first["id"] and other["id"] != first["id"]


def test_a_retry_answers_from_the_receipt_and_an_old_request_keeps_its_hash(loaded_manifest) -> None:
    reason = _record(loaded_manifest, "Reason")
    first = _record(loaded_manifest, "Go", because_of=[reason["id"]], request_id="go-1")
    assert _record(loaded_manifest, "Go", because_of=[reason["id"]], request_id="go-1")["id"] == first["id"]
    with pytest.raises(ValueError, match="different input"):
        _record(loaded_manifest, "Go", request_id="go-1")
    plain = {"text": "Go", "domain": "global", "agent": "agent-a"}
    assert request_hash(plain) == request_hash({**plain, "because_of": None, "replaces": []})


def test_reverting_and_applying_the_migration_again_keeps_the_links(loaded_manifest, chronicle_sandbox, monkeypatch,
                                                                    capsys) -> None:
    old = _record(loaded_manifest, "Old way")
    _record(loaded_manifest, "New way", replaces=[old["id"]], because_of=[_record(loaded_manifest, "Why")["id"]])
    before = _rows(loaded_manifest)
    assert len(before) == 2
    monkeypatch.setattr(sys, "argv", ["chronicle", "--manifest", str(chronicle_sandbox.manifest_path), "migrate", "--revert", "20"])
    assert cli.main() == 0
    assert json.loads(capsys.readouterr().out)["schema_version"] == 19
    config = config_from_manifest(loaded_manifest)
    with connect(config.db_path) as connection:
        assert connection.execute("SELECT 1 FROM sqlite_master WHERE name = 'event_links'").fetchone() is None
        assert links.replacements(connection) == {}  # a newer reader beside an older database
    assert [item.version for item in prepare_database(config, allow_upgrade=True).applied] == [20]
    assert _rows(loaded_manifest) == before


def test_the_command_line_names_links(chronicle_sandbox, loaded_manifest, monkeypatch, capsys) -> None:
    old = _record(loaded_manifest, "Old way")
    monkeypatch.setattr(sys, "argv", ["chronicle", "--manifest", str(chronicle_sandbox.manifest_path), "record", "New way",
                                      "--project", "demo", "--replaces", old["id"][:8]])
    assert cli.main() == 0
    assert _item(loaded_manifest, old["id"])["replaced_by"] == f"event:{json.loads(capsys.readouterr().out)['id']}"


def test_agents_name_links_and_follow_them_over_mcp(chronicle_sandbox, loaded_manifest) -> None:
    server = build_server(manifest_path=chronicle_sandbox.manifest_path, profile="chronicler")

    async def call(name: str, **arguments) -> dict:
        result = await server.call_tool(name, arguments)
        content = getattr(result, "content", None) or (result[0] if isinstance(result, tuple) else result)
        return json.loads(content[0].text)

    async def work() -> dict:
        reason = await call("record_event", text="Users ask for dark mode", project="demo")
        decision = await call("record_event", text="Build dark mode", project="demo", because_of=[reason["id"]])
        return (await call("get_memory", ids=[decision["id"]], trace="why"))["items"][0]["trace"]["chain"][0]

    assert asyncio.run(work())["text"] == "Users ask for dark mode"
