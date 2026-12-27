"""The agent surface: six tools, writes without a gate, short recall hits, full records on request."""

from __future__ import annotations

import asyncio
import json
from typing import Any

import pytest

from max_chronicle import service
from max_chronicle.agent_surface import GIST_CHARS, get_items, gist, index_view, write_receipt
from max_chronicle.mcp_server import build_server


def _decode(result: Any) -> Any:
    result = getattr(result, "content", result)  # SDK 2: a CallToolResult
    if isinstance(result, tuple):
        return _decode(result[0])
    if isinstance(result, list) and result and hasattr(result[0], "text"):
        return json.loads(result[0].text)
    return result


def _tools(manifest_path, profile: str) -> set[str]:
    async def collect() -> set[str]:
        server = build_server(manifest_path=manifest_path, profile=profile)
        return {tool.name for tool in await server.list_tools()}

    return asyncio.run(collect())


def _call(server, name: str, arguments: dict) -> Any:
    return asyncio.run(server.call_tool(name, arguments))


AGENT_TOOLS = {"startup_bundle", "query_memory", "get_memory", "record_event", "recent_events", "state_at"}
ADMIN_TOOLS = {"query_context", "sources_audit", "activate_agent", "capture_snapshot", "entity_admin"}


def test_the_default_surface_is_the_six_tools_agents_use(chronicle_sandbox) -> None:
    assert _tools(chronicle_sandbox.manifest_path, "chronicler") == AGENT_TOOLS


def test_the_admin_profile_adds_the_maintenance_tools(chronicle_sandbox) -> None:
    assert _tools(chronicle_sandbox.manifest_path, "admin") >= AGENT_TOOLS | ADMIN_TOOLS


def test_the_read_only_profile_cannot_write(chronicle_sandbox) -> None:
    assert _tools(chronicle_sandbox.manifest_path, "readonly") == AGENT_TOOLS - {"record_event"}


def test_a_write_needs_no_startup_and_carries_a_reminder_until_one(chronicle_sandbox) -> None:
    server = build_server(manifest_path=chronicle_sandbox.manifest_path, profile="chronicler")

    async def run() -> tuple[dict, dict]:
        first = _decode(await server.call_tool("record_event", {
            "text": "Decided to ship on Tuesdays", "agent": "agent-a", "project": "alpha"}))
        await server.call_tool("startup_bundle", {"agent": "agent-a", "project": "alpha"})
        second = _decode(await server.call_tool("record_event", {
            "text": "Decided to keep the Tuesday release", "agent": "agent-a", "project": "alpha"}))
        return first, second

    first, second = asyncio.run(run())

    assert first["chronicle_status"] == "stored" and first["notice"] == "startup_not_read"
    assert "startup_bundle" in first["hint"]
    assert second["chronicle_status"] == "stored" and "notice" not in second


def test_the_reminder_is_per_agent_not_per_connection(chronicle_sandbox) -> None:
    """A reconnect (a new MCP session) keeps what the agent read; the old gate lost it."""
    first = build_server(manifest_path=chronicle_sandbox.manifest_path, profile="chronicler")
    asyncio.run(first.call_tool("startup_bundle", {"agent": "agent-a", "project": "alpha"}))

    stored = _decode(_call(first, "record_event", {"text": "Finding: cache warmed", "agent": "agent-a",
                                                   "project": "alpha"}))
    other_agent = _decode(_call(first, "record_event", {"text": "Finding: queue drained", "agent": "agent-b",
                                                        "project": "alpha"}))

    assert "notice" not in stored and other_agent["notice"] == "startup_not_read"


def test_startup_with_a_task_returns_its_checkpoint(chronicle_sandbox, loaded_manifest) -> None:
    service.record_event(loaded_manifest, {
        "agent": "agent-a", "domain": "global", "project": "alpha", "task_id": "migrate",
        "text": "Handoff", "checkpoint": {"goal": "Move storage to SQLite", "next_steps": ["Run the backfill"]}})
    server = build_server(manifest_path=chronicle_sandbox.manifest_path, profile="chronicler")

    payload = _decode(_call(server, "startup_bundle", {"agent": "agent-b", "project": "alpha", "task_id": "migrate"}))

    assert "Chronicle memory brief" in payload["brief"]
    assert payload["task_context"]["checkpoint"]["checkpoint"]["goal"] == "Move storage to SQLite"
    assert payload["task_context"]["cursor"]


def test_a_task_is_told_once_and_a_return_gets_only_what_is_new(chronicle_sandbox, loaded_manifest) -> None:
    def write(text: str, **fields) -> dict:
        return service.record_event(loaded_manifest, {"agent": "agent-a", "domain": "global", "project": "alpha", "text": text, **fields})

    write("Ship from the tag", task_id="ship", fact={"slot": "ship.from", "value": "the tag", "kind": "decision"})
    for number in range(12):  # newer facts of the project must not push out the task's own
        write(f"Rule {number}", fact={"slot": f"rule.{number}", "value": "yes", "kind": "decision"})
    write("Half done", task_id="ship", why="The key arrives on Monday",
          checkpoint={"goal": "Ship it", "next_steps": ["Test"], "status": "blocked"})
    server = build_server(chronicle_sandbox.manifest_path)

    async def start(**arguments) -> dict:
        return json.loads((await server.call_tool("startup_bundle", {"project": "alpha", "task_id": "ship", **arguments}))
                          .content[0].text)

    first = asyncio.run(start(limit=5))
    context = first["task_context"]
    assert context["checkpoint"]["checkpoint"] == {"goal": "Ship it", "next_steps": ["Test"], "status": "blocked"}
    assert context["checkpoint"]["why"] == "The key arrives on Monday"
    assert [fact["slot"] for fact in context["current_facts"]] == ["ship.from"]
    assert all("Half done" not in change.get("text", "") for change in context["changes"])
    assert "rule.11 = yes" in first["brief"] and "rule.0" in first["brief"]  # by value and by name

    again = asyncio.run(start(since=context["cursor"]))
    assert "brief" not in again and again["task_context"] == {"changes": [], "cursor": context["cursor"]}
    write("Key arrived", task_id="ship")
    news = asyncio.run(start(since=context["cursor"]))["task_context"]
    assert [change["text"] for change in news["changes"]] == ["Key arrived"]


def test_startup_without_a_task_stays_the_brief(chronicle_sandbox) -> None:
    server = build_server(manifest_path=chronicle_sandbox.manifest_path, profile="chronicler")

    payload = _decode(_call(server, "startup_bundle", {"agent": "agent-a", "project": "alpha"}))

    assert set(payload) >= {"brief", "project", "counts"} and "task_context" not in payload


def test_gist_flattens_and_cuts_on_a_character_budget() -> None:
    text, cut = gist("line one\n\n   line two " + "x" * 400)

    assert "\n" not in text and len(text) == GIST_CHARS and text.endswith("…") and cut
    assert gist("short") == ("short", False) and gist(None) == (None, False)


def _hit(**fields) -> dict:
    return {"event_id": "e1", "text": "Decided", "why": None, "checkpoint": "", "facts": [], "project": "alpha",
            "task_id": None, "agent": "claude", "category": "decision", "occurred_at_utc": "2026-10-01T10:00:00Z",
            "source_files": [], "score": 0.9, "channels": {"words": [], "coverage": 0.0, "vector_similarity": None},
            "provenance": {"big": "x" * 999}, **fields}


def test_index_view_is_one_list_best_first_a_line_per_hit() -> None:
    response = {
        "query": "clear cache rule", "project": "alpha",
        "results": [_hit(text="Opening. " * 60 + "Decided to clear the cache first. " + "y " * 100, score=0.7,
                         channels={"words": ["clear", "cache"], "coverage": 0.6, "vector_similarity": 0.71234})],
        "notes": [{"document_id": "d1", "title": "Cache", "heading": "Rule", "text": "Clear it.", "project": None,
                   "modified_at_utc": "2026-09-01T00:00:00Z", "score": 0.9,
                   "channels": {"words": ["clear"], "coverage": 0.3, "vector_similarity": 0.6}}],
        "no_confident_match": True, "degraded": False, "hint": "verify",
    }

    view = index_view(response)

    note, event = view["results"]
    assert note == {"id": "note:d1", "when": "2026-09-01", "title": "Cache", "section": "Rule", "text": "Clear it.",
                    "match": "1 of 3 words (clear); meaning 0.60", "trust": "note"}
    assert event["id"] == "event:e1" and "clear the cache first" in event["text"] and event["more"] is True
    assert event["match"] == "2 of 3 words (clear, cache); meaning 0.71" and "provenance" not in event
    assert view["no_confident_match"] is True and view["hint"] == "verify" and "get_memory" in view["next"]
    assert [hit["id"] for hit in index_view(response, limit=1)["results"]] == ["note:d1"]


def test_a_hit_shows_the_field_that_answers() -> None:
    checkpointed = _hit(text="Handoff.", checkpoint="Wired the decoder. Ask about the quokka licence.")
    decided = _hit(facts=[{"id": "f1", "slot": "backup.retention", "value": "7 daily"}])

    from_checkpoint = index_view({"query": "quokka licence", "results": [checkpointed]})["results"][0]
    from_fact = index_view({"query": "backup retention", "results": [decided]})["results"][0]

    assert from_checkpoint["from"] == "checkpoint" and "quokka licence" in from_checkpoint["text"]
    assert from_fact["from"] == "fact" and from_fact["text"] == "backup.retention = 7 daily"
    assert from_fact["fact"] == "fact:f1"  # what `fact.supersedes` asks for


def test_a_write_answers_with_a_receipt_not_with_the_record() -> None:
    stored = {"id": "e1", "observation_id": "o1", "fact_id": None, "chronicle_status": "stored", "text": "long " * 300,
              "project": "alpha", "category": "note", "memory_guard": {"visibility": "default", "signals": [1, 2]},
              "chronicle_db_path": "/home/x/chronicle.db", "chronicle_error": None,
              "evidence": [{"path": "/a", "status": "archived"}, {"path": "b", "status": "missing", "sha256": None}]}

    receipt = write_receipt(stored)

    assert receipt == {"chronicle_status": "stored", "id": "e1", "observation_id": "o1", "project": "alpha",
                       "category": "note", "evidence_not_archived": [{"path": "b", "status": "missing"}]}
    quarantined = write_receipt(stored | {"memory_guard": {"visibility": "raw_only", "reason": "Looks like chatter."}})
    assert quarantined["quarantined"] == "Looks like chatter."


def test_recall_over_mcp_defaults_to_the_index_and_full_on_request(chronicle_sandbox, loaded_manifest) -> None:
    stored = service.record_event(loaded_manifest, {"agent": "agent-a", "domain": "global", "project": "alpha",
                                                    "text": "Decided to move the gateway to port 9000"})
    server = build_server(manifest_path=chronicle_sandbox.manifest_path, profile="chronicler")

    index = _decode(_call(server, "query_memory", {"query": "gateway port", "project": "alpha"}))
    full = _decode(_call(server, "query_memory", {"query": "gateway port", "project": "alpha", "detail": "full"}))

    assert index["results"][0]["id"] == f"event:{stored['id']}" and "provenance" not in index["results"][0]
    assert full["results"][0]["event_id"] == stored["id"] and "provenance" in full["results"][0]


def test_get_memory_returns_full_records_and_names_the_missing(chronicle_sandbox, loaded_manifest) -> None:
    stored = service.record_event(loaded_manifest, {"agent": "agent-a", "domain": "global", "project": "alpha",
                                                    "text": "Decided to move the gateway", "why": "load test"})
    hidden = service.record_event(loaded_manifest, {"agent": "agent-a", "domain": "global", "text": "Quarantined",
                                                    "memory_guard": {"visibility": "raw_only"}})
    server = build_server(manifest_path=chronicle_sandbox.manifest_path, profile="chronicler")

    payload = _decode(_call(server, "get_memory", {"ids": [f"event:{stored['id']}", hidden["id"], "note:nope"]}))

    assert [item["id"] for item in payload["items"]] == [f"event:{stored['id']}"]
    assert payload["items"][0]["why"] == "load test" and "provenance" in payload["items"][0]
    assert payload["missing"] == [hidden["id"], "note:nope"]


def test_get_items_rejects_no_ids_and_too_many_ids(loaded_manifest) -> None:
    with pytest.raises(ValueError):
        get_items(loaded_manifest, [])
    with pytest.raises(ValueError):
        get_items(loaded_manifest, [f"event:{index}" for index in range(21)])


def test_get_items_reads_ids_as_agents_type_them(loaded_manifest) -> None:
    """One odd id used to fail the whole call of twenty."""
    stored = service.record_event(loaded_manifest, {"agent": "agent-a", "domain": "global", "text": "Moved the gateway"})
    event_id = stored["id"]

    payload = get_items(loaded_manifest, [f" event:{event_id}", f"EVENT: {event_id} ", event_id, "event:", "task:7"])

    assert [item["id"] for item in payload["items"]] == [f"event:{event_id}"]
    assert payload["missing"] == ["event:", "task:7"]


def test_a_fact_id_from_the_brief_returns_the_fact_and_its_event(loaded_manifest) -> None:
    stored = service.record_event(loaded_manifest, {
        "agent": "agent-a", "domain": "global", "project": "alpha", "text": "Gateway port decided",
        "fact": {"slot": "gateway.port", "value": "9000", "kind": "decision"}})
    hidden = service.record_event(loaded_manifest, {
        "agent": "agent-a", "domain": "global", "text": "Quarantined fact",
        "fact": {"slot": "hidden.slot", "value": "x", "kind": "decision"},
        "memory_guard": {"visibility": "raw_only"}})

    payload = get_items(loaded_manifest, [stored["fact_id"], f"fact:{stored['fact_id']}", f"fact:{hidden['fact_id']}"])

    assert [item["id"] for item in payload["items"]] == [f"fact:{stored['fact_id']}"]
    fact = payload["items"][0]
    assert fact["slot"] == "gateway.port" and fact["value"] == "9000" and fact["current"]
    assert fact["event"]["id"] == f"event:{stored['id']}"
    assert payload["missing"] == [f"fact:{hidden['fact_id']}"]


def test_the_index_says_when_meaning_search_saw_part_of_the_memory() -> None:
    response = {"results": [], "vector_coverage": {"model_key": "m", "eligible": 10, "compatible": 4,
                                                   "missing_or_incompatible": 6}}

    assert index_view(response)["vector_coverage"] == {"eligible": 10, "missing_or_incompatible": 6}
    assert "vector_coverage" not in index_view({"results": [], "vector_coverage": {"missing_or_incompatible": 0}})


def test_a_cursor_saved_from_the_bundle_resumes_in_the_brief(chronicle_sandbox, loaded_manifest) -> None:
    """The default moved from the bundle to the brief; a saved cursor must survive it."""
    service.record_event(loaded_manifest, {
        "agent": "agent-a", "domain": "global", "project": "alpha", "task_id": "migrate",
        "text": "Handoff", "checkpoint": {"goal": "Move storage", "next_steps": ["Backfill"]}})
    server = build_server(manifest_path=chronicle_sandbox.manifest_path, profile="chronicler")
    bundle = _decode(_call(server, "startup_bundle", {"agent": "agent-b", "project": "alpha", "task_id": "migrate",
                                                      "mode": "bundle"}))
    service.record_event(loaded_manifest, {
        "agent": "agent-a", "domain": "global", "project": "alpha", "task_id": "migrate", "text": "Backfill started"})

    resumed = _decode(_call(server, "startup_bundle", {"agent": "agent-b", "project": "alpha", "task_id": "migrate",
                                                       "since": bundle["task_context"]["cursor"]}))

    assert [change["text"] for change in resumed["task_context"]["changes"]] == ["Backfill started"]


def test_a_brief_start_respects_the_limit_asked(chronicle_sandbox, loaded_manifest) -> None:
    for index in range(4):
        service.record_event(loaded_manifest, {"agent": "agent-a", "domain": "global", "project": "alpha",
                                               "task_id": "migrate", "text": f"Step {index}"})
    server = build_server(manifest_path=chronicle_sandbox.manifest_path, profile="chronicler")

    payload = _decode(_call(server, "startup_bundle", {"project": "alpha", "task_id": "migrate", "limit": 1}))

    assert [change["text"] for change in payload["task_context"]["changes"]] == ["Step 3"]


def test_a_bundle_only_argument_returns_the_bundle(chronicle_sandbox) -> None:
    server = build_server(manifest_path=chronicle_sandbox.manifest_path, profile="chronicler")

    payload = _decode(_call(server, "startup_bundle", {"agent": "agent-a", "project": "alpha", "focus": "gateway"}))

    assert "brief" not in payload and "counts" not in payload


def test_prompts_treat_an_unfilled_placeholder_as_no_argument(chronicle_sandbox) -> None:
    """Slash-command clients sent the literal "$1"; every render failed on it."""
    server = build_server(manifest_path=chronicle_sandbox.manifest_path, profile="chronicler")

    async def run():
        names = {prompt.name for prompt in await server.list_prompts()}
        rendered = await server.get_prompt("continue_work", {"project": "$1", "task_id": "$2"})
        return names, rendered

    names, rendered = asyncio.run(run())

    assert names == {"continue_work", "reconstruct_moment"}
    assert "Chronicle memory brief" in rendered.messages[0].content.text


def test_each_hit_says_how_much_stands_behind_it() -> None:
    from max_chronicle.agent_surface import trust

    one = {"provenance": {"observations": [{"agent": "claude", "evidence": []}], "facts": []}}
    two = {"provenance": {"observations": [{"agent": "claude"}, {"agent": "codex"}], "facts": []}}
    archived = {"provenance": {"observations": [{"agent": "claude",
                                                 "evidence": [{"path": "/a", "status": "archived"}]}]}}
    pointer = {"provenance": {"observations": [{"agent": "claude",
                                                "evidence": [{"path": "/a", "status": "pointer_only"}]}]}}
    guess = {"provenance": {"observations": [{"agent": "claude"}], "facts": [{"kind": "assumption"}]}}

    assert [trust(hit) for hit in (one, two, archived, pointer, guess)] == [
        "assertion", "confirmed", "evidence", "assertion", "assumption"]
    assert trust({}) == "assertion"


def test_recall_over_mcp_marks_an_archived_source_as_evidence(chronicle_sandbox, loaded_manifest, tmp_path) -> None:
    source = tmp_path / "decision.md"
    source.write_text("We move the gateway to port 9000.\n", encoding="utf-8")
    service.record_event(loaded_manifest, {"agent": "agent-a", "domain": "global", "project": "alpha",
                                           "text": "Decided to move the gateway to port 9000",
                                           "source_files": [str(source)]})
    service.record_event(loaded_manifest, {"agent": "agent-a", "domain": "global", "project": "alpha",
                                           "text": "Guessed the gateway port might be 8080"})
    server = build_server(manifest_path=chronicle_sandbox.manifest_path, profile="chronicler")

    hits = _decode(_call(server, "query_memory", {"query": "gateway port", "project": "alpha"}))["results"]

    by_text = {hit["text"]: hit["trust"] for hit in hits}
    assert by_text["Decided to move the gateway to port 9000"] == "evidence"
    assert by_text["Guessed the gateway port might be 8080"] == "assertion"


def test_an_assumption_stays_an_assumption_whatever_is_attached() -> None:
    from max_chronicle.agent_surface import trust

    attached = {"provenance": {"observations": [{"agent": "a", "evidence": [{"status": "archived"}]},
                                                {"agent": "b"}],
                               "facts": [{"kind": "assumption"}]}}
    many = {"provenance": {"observations": [{"agent": "a"}], "facts": [],
                           "summary": {"agents": 2, "archived_evidence": False}}}

    assert trust(attached) == "assumption"
    assert trust(many) == "confirmed"  # the summary counts observations beyond the five listed


def test_provenance_counts_every_observation_under_canonical_names(loaded_manifest) -> None:
    from max_chronicle.memory import event_provenance
    from max_chronicle.store import config_from_manifest

    stored = service.record_event(loaded_manifest, {"agent": "claude", "domain": "global", "text": "Shared finding"})
    for spelling in ("Claude-Code", "claude-mac"):
        service.record_event(loaded_manifest, {"agent": spelling, "domain": "global", "text": "Shared finding"})

    summary = event_provenance(config_from_manifest(loaded_manifest), stored["id"])["summary"]

    assert summary == {"agents": 1, "archived_evidence": False}
