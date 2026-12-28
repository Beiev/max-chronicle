"""The page of what waits for the operator: which questions it shows, what an answer changes, and taking it back."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from itertools import count
import json

import pytest

from max_chronicle import curation, edits, service, waiting
from max_chronicle.agent_surface import get_items, index_view
from max_chronicle.brief import build_brief
from max_chronicle.memory import task_context, task_states
from max_chronicle.recall import query_memory
from max_chronicle.store import config_from_manifest, open_connection

NOW = datetime.now(timezone.utc)
COUNTER = count(1)
ASK = {"question": "Delete the old export?", "suggest": "Delete it", "other": "Keep it"}


@pytest.fixture(autouse=True)
def offline(monkeypatch):
    monkeypatch.setenv("CHRONICLE_FEATURE_EVENT_EMBEDDINGS", "0")
    monkeypatch.setattr("max_chronicle.embeddings.embed_text", lambda *args, **kwargs: None)


def _record(manifest, text: str, **fields) -> str:
    stored = service.record_event(manifest, {"agent": "agent-a", "domain": "global", "project": "demo", "category": "note",
                                             "text": text, **fields}, append_compat=False)
    return f"event:{stored['id']}"


def _task(manifest, task_id: str, *, project: str = "demo", days: int = 0, **checkpoint) -> str:
    """A task with one checkpoint, *days* old."""
    target = _record(manifest, f"Checkpoint {next(COUNTER)} of {task_id}", project=project, task_id=task_id,
                     checkpoint={"goal": f"Do {task_id}", "next_steps": ["Go on"], **checkpoint})
    if days:
        _age(manifest, target, days)
    return target


def _age(manifest, target: str, days: int) -> None:
    when = (NOW - timedelta(days=days)).strftime("%Y-%m-%dT%H:%M:%S.000Z")
    with open_connection(config_from_manifest(manifest)) as connection:
        connection.execute("UPDATE event_observations SET recorded_at_utc = ? WHERE event_id = ?", (when, target[6:]))
        connection.execute("UPDATE events SET recorded_at_utc = ?, occurred_at_utc = ? WHERE id = ?", (when, when, target[6:]))
        connection.commit()


def _page(manifest, days: int = 0) -> dict:
    return waiting.payload(manifest, now=datetime.now(timezone.utc) + timedelta(days=days))


def _rows(manifest, days: int = 0) -> dict[str, dict]:
    return {row["key"]: row for row in _page(manifest, days)["rows"]}


def _say(manifest, key: str, said: str = "yes", **fields) -> dict:
    row = _rows(manifest)[key]
    return edits.take(manifest, {"action": "answer", "target": key, "said": said, "seen": row["seen"], **fields})


def _states(manifest) -> dict[str, str]:
    config = config_from_manifest(manifest)
    with open_connection(config) as connection:
        return {f"{task['project']}/{task['task_id']}": task["state"] for task in task_states(connection, config.identities)}


# ---------------------------------------------------------------------------
# A record that asks
# ---------------------------------------------------------------------------


def test_nothing_waits_in_a_memory_without_questions(loaded_manifest) -> None:
    _record(loaded_manifest, "Keep seven copies", category="decision")
    _task(loaded_manifest, "alpha", open_questions=["Which disk?"])
    _task(loaded_manifest, "beta", days=20)
    page = _page(loaded_manifest)
    assert page["rows"] == [] and page["answered"] == []
    assert page["tasks"]["work"] >= 1 and page["tasks"]["asleep"] >= 1


def test_an_answer_for_an_agent_is_a_decision_on_its_task(loaded_manifest) -> None:
    _task(loaded_manifest, "disk", days=20)
    asked = _record(loaded_manifest, "The export takes 200 GB", why="Nobody read it since May", task_id="disk", ask=ASK)
    row = _rows(loaded_manifest)[asked]
    assert (row["section"], row["settles"], row["question"], row["suggest"], row["other"], row["why"]) == (
        "answer", False, "Delete the old export?", "Delete it", "Keep it", "Nobody read it since May")
    assert _states(loaded_manifest)["demo/disk"] == "dormant"  # a question is not work on the task

    done = _say(loaded_manifest, asked)
    assert _rows(loaded_manifest) == {}
    assert _states(loaded_manifest)["demo/disk"] == "active"  # the answer wakes the task that asked
    context = task_context(loaded_manifest, domain=None, project="demo", task_id="disk")
    assert "Delete it" in context["changes"][-1]["text"] or "Delete it" in context["changes"][0]["text"]
    brief = build_brief(loaded_manifest, project="demo")["text"]
    assert "The operator answered “Delete the old export?”" in brief and "Delete it." in brief
    item = get_items(loaded_manifest, [asked])["items"][0]
    assert item["answer"]["said"] == "Delete it" and item["answer"]["event"] == done["record"]
    answer = get_items(loaded_manifest, [done["record"]])["items"][0]
    assert (answer["agent"], answer["category"]) == ("operator", "decision")
    assert answer["links"]["because_of"][0]["id"] == asked


def test_the_other_answer_is_told_in_its_own_words(loaded_manifest) -> None:
    asked = _record(loaded_manifest, "The export takes 200 GB", ask=ASK)
    done = _say(loaded_manifest, asked, "no")
    assert get_items(loaded_manifest, [done["record"]])["items"][0]["text"].endswith("Keep it.")
    plain = _record(loaded_manifest, "Another", ask={"question": "Publish?", "suggest": "Publish"})
    assert "No, leave it as it is." in get_items(loaded_manifest, [_say(loaded_manifest, plain, "no")["record"]])["items"][0]["text"]


def test_an_answer_taken_back_leaves_nothing_behind(loaded_manifest) -> None:
    _task(loaded_manifest, "disk")
    asked = _record(loaded_manifest, "The export takes 200 GB", task_id="disk", ask=ASK)
    before = build_brief(loaded_manifest, project="demo")["text"]
    done = _say(loaded_manifest, asked)
    answered = _page(loaded_manifest)["answered"]
    assert [(one["event"], one["label"], one["question"]) for one in answered] == [
        (done["record"], "Delete it", "Delete the old export?")]
    edits.take(loaded_manifest, {"action": "unanswer", "target": done["record"]})
    assert asked in _rows(loaded_manifest) and _page(loaded_manifest)["answered"] == []
    assert build_brief(loaded_manifest, project="demo")["text"] == before
    assert get_items(loaded_manifest, [done["record"]])["missing"] == [done["record"]]
    assert edits.take(loaded_manifest, {"action": "unanswer", "target": done["record"]})["status"] == "unchanged"


def test_a_question_put_off_comes_back(loaded_manifest) -> None:
    asked = _record(loaded_manifest, "The export takes 200 GB", ask=ASK)
    _say(loaded_manifest, asked, "later")
    assert _rows(loaded_manifest) == {}
    assert asked not in _rows(loaded_manifest, days=waiting.LATER_DAYS - 1)
    assert asked in _rows(loaded_manifest, days=waiting.LATER_DAYS + 1)
    assert get_items(loaded_manifest, [asked])["items"][0]["answer"] == "waits for the operator"


def test_a_question_goes_with_its_record_and_with_its_task(loaded_manifest) -> None:
    first = _record(loaded_manifest, "The export takes 200 GB", ask=ASK)
    _record(loaded_manifest, "The export is gone", replaces=[first])
    _task(loaded_manifest, "disk")
    _record(loaded_manifest, "The disk is full", task_id="disk", ask={"question": "Buy a disk?", "suggest": "Buy"})
    assert [row["question"] for row in _rows(loaded_manifest).values()] == ["Buy a disk?"]
    _record(loaded_manifest, "Bought", task_id="disk", checkpoint={"goal": "Do disk", "status": "completed"})
    assert _rows(loaded_manifest) == {}


# ---------------------------------------------------------------------------
# Two records at odds
# ---------------------------------------------------------------------------


def _odds(manifest) -> tuple[str, str, str]:
    old = _record(manifest, "Two people check the quality", category="decision")
    new = _record(manifest, "The manager checks the quality", category="decision")
    asked = _record(manifest, "Two decisions on who checks the quality", why="The call of 18 December came later", ask={
        "question": "Who checks the quality?", "suggest": "The manager", "was": "Two people", "now": "The manager alone",
        "if_agreed": {"replace": [old[6:14]], "by": new}})
    return old, new, asked


def test_agreeing_puts_the_older_record_out_of_date(loaded_manifest) -> None:
    old, new, asked = _odds(loaded_manifest)
    row = _rows(loaded_manifest)[asked]
    assert (row["section"], row["settles"], row["was"]["text"], row["now"]["text"]) == ("differ", True, "Two people", "The manager alone")
    assert [source["id"] for source in row["sources"]] == [old, new, asked]
    done = _say(loaded_manifest, asked)
    before = get_items(loaded_manifest, [old])["items"][0]
    assert before["replaced_by"] == new
    assert "Two people check" not in build_brief(loaded_manifest, project="demo")["text"]
    assert index_view(query_memory(loaded_manifest, query="checks the quality"))["results"][0]["id"] != old
    edits.take(loaded_manifest, {"action": "unanswer", "target": done["record"]})
    assert "replaced_by" not in get_items(loaded_manifest, [old])["items"][0] and asked in _rows(loaded_manifest)


def test_the_older_record_can_be_the_one_that_holds(loaded_manifest) -> None:
    old, new, asked = _odds(loaded_manifest)
    _say(loaded_manifest, asked, "old")
    items = {item["id"]: item for item in get_items(loaded_manifest, [old, new])["items"]}
    assert "stale" in items[new] and "stale" not in items[old] and "replaced_by" not in items[old]
    assert get_items(loaded_manifest, [asked])["items"][0]["answer"]["said"] == "the older record holds"


def test_both_records_can_hold(loaded_manifest) -> None:
    old, new, asked = _odds(loaded_manifest)
    _say(loaded_manifest, asked, "no")
    assert _rows(loaded_manifest) == {}
    assert not any({"stale", "replaced_by"} & set(item) for item in get_items(loaded_manifest, [old, new])["items"])


def test_the_asking_record_can_itself_be_what_holds(loaded_manifest) -> None:
    old = _record(loaded_manifest, "A minute is $1, a photo is $2", category="decision")
    asked = _record(loaded_manifest, "A minute is $3, a photo is $2", ask={
        "question": "What does a minute cost?", "suggest": "$3", "if_agreed": {"replace": [old]}})
    row = _rows(loaded_manifest)[asked]
    assert (row["was"]["text"], row["now"]["text"]) == ("A minute is $1, a photo is $2", "A minute is $3, a photo is $2")
    assert row["was"]["when"] and row["now"]["when"] is None  # the day of the question is not the day of the price
    _say(loaded_manifest, asked)
    assert get_items(loaded_manifest, [old])["items"][0]["replaced_by"] == asked


def test_a_pair_settled_elsewhere_no_longer_waits(loaded_manifest) -> None:
    old, new, asked = _odds(loaded_manifest)
    edits.take(loaded_manifest, {"action": "link", "target": new, "of": old, "relation": "replaces"})
    assert _rows(loaded_manifest) == {}


def test_a_record_that_took_a_fact_since_is_not_put_out_of_date(loaded_manifest) -> None:
    old, _new, asked = _odds(loaded_manifest)
    with open_connection(config_from_manifest(loaded_manifest)) as connection:
        donor = _record(loaded_manifest, "A fact", fact={"slot": "quality.owner", "value": "two", "kind": "decision"})
        connection.execute("UPDATE facts SET event_id = ? WHERE event_id = ?", (old[6:], donor[6:]))
        connection.commit()
    with pytest.raises(PermissionError, match="quality.owner"):
        _say(loaded_manifest, asked)
    assert asked in _rows(loaded_manifest)


# ---------------------------------------------------------------------------
# Tasks
# ---------------------------------------------------------------------------


def test_a_record_can_ask_to_close_tasks(loaded_manifest) -> None:
    for name in ("one", "two", "three"):
        _task(loaded_manifest, name)
    asked = _record(loaded_manifest, "All three are in the archive", ask={
        "question": "Three tasks are finished: close them?", "suggest": "Close",
        "if_agreed": {"close": ["one", "demo/two", "THREE"]}})
    row = _rows(loaded_manifest)[asked]
    assert (row["section"], row["tasks"]["count"], row["tasks"]["work"]) == ("close", 3, 3)
    done = _say(loaded_manifest, asked)
    assert {name: state for name, state in _states(loaded_manifest).items() if name.startswith("demo/")} == dict.fromkeys(
        ("demo/one", "demo/two", "demo/three"), "completed")
    assert "Do one" not in build_brief(loaded_manifest, project="demo")["text"]
    # A checkpoint with steps reopens one of them, as it reopens any closed task.
    _task(loaded_manifest, "one")
    assert _states(loaded_manifest)["demo/one"] == "active"
    edits.take(loaded_manifest, {"action": "unanswer", "target": done["record"]})
    assert _states(loaded_manifest)["demo/two"] == "active"


def test_a_project_on_hold_rests_until_somebody_works_on_it(loaded_manifest) -> None:
    for name in ("one", "two"):
        _task(loaded_manifest, name, project="game")
    _task(loaded_manifest, "other")
    asked = _record(loaded_manifest, "The operator put the game on hold", project="game", ask={
        "question": "The game is on hold: let its tasks rest?", "suggest": "Let them rest", "if_agreed": {"rest": "game"}})
    _say(loaded_manifest, asked)
    states = _states(loaded_manifest)
    assert (states["game/one"], states["game/two"], states["demo/other"]) == ("dormant", "dormant", "active")
    _record(loaded_manifest, "Back at it", project="game", task_id="two")
    states = _states(loaded_manifest)
    assert (states["game/one"], states["game/two"]) == ("dormant", "active")


def test_a_silent_project_is_one_question(loaded_manifest) -> None:
    for name in ("one", "two", "three"):
        _task(loaded_manifest, name, project="old", days=40)
    _task(loaded_manifest, "lone", project="small", days=50)
    _task(loaded_manifest, "asleep", project="mixed", days=50)
    _task(loaded_manifest, "awake", project="mixed")
    _task(loaded_manifest, "fresh", project="resting", days=20)
    rows = _rows(loaded_manifest)
    assert set(rows) == {"silent:old", "silent"}
    assert rows["silent:old"]["tasks"]["count"] == 3 and rows["silent:old"]["project"] == "old"
    assert [name["task_id"] for name in rows["silent"]["tasks"]["names"]] == ["lone"]
    _say(loaded_manifest, "silent:old")
    assert {state for name, state in _states(loaded_manifest).items() if name.startswith("old/")} == {"cancelled"}
    assert set(_rows(loaded_manifest)) == {"silent"}


def test_a_project_left_asleep_is_not_asked_about_again(loaded_manifest) -> None:
    for name in ("one", "two", "three"):
        _task(loaded_manifest, name, project="old", days=40)
    _say(loaded_manifest, "silent:old", "no")
    assert _rows(loaded_manifest) == {} and _rows(loaded_manifest, days=300) == {}
    assert _states(loaded_manifest)["old/one"] == "dormant"
    # Work on it again, and its silence is a new question.
    _task(loaded_manifest, "one", project="old")
    assert _rows(loaded_manifest) == {}
    assert _rows(loaded_manifest, days=waiting.SILENT_DAYS + 1)["silent"]["tasks"]["count"] == 1


def test_tasks_with_nothing_left_are_offered_for_closing(loaded_manifest) -> None:
    _task(loaded_manifest, "done", days=3, next_steps=[])
    _task(loaded_manifest, "just-now", next_steps=[])
    _task(loaded_manifest, "unsure", days=3, next_steps=[], open_questions=["Is it?"])
    rows = _rows(loaded_manifest)
    assert [name["task_id"] for name in rows["finished"]["tasks"]["names"]] == ["done"]
    _say(loaded_manifest, "finished")
    assert _states(loaded_manifest)["demo/done"] == "completed" and _rows(loaded_manifest) == {}


def test_a_task_is_asked_about_once(loaded_manifest) -> None:
    _task(loaded_manifest, "done", days=3, next_steps=[])
    asked = _record(loaded_manifest, "It is in the archive", ask={
        "question": "Close it?", "suggest": "Close", "if_agreed": {"close": ["done"]}})
    assert set(_rows(loaded_manifest)) == {asked}


def test_an_answer_to_tasks_the_reader_did_not_see_is_refused(loaded_manifest) -> None:
    _task(loaded_manifest, "done", days=3, next_steps=[])
    seen = _rows(loaded_manifest)["finished"]["seen"]
    _task(loaded_manifest, "also-done", days=3, next_steps=[])
    with pytest.raises(PermissionError, match="changed"):
        edits.take(loaded_manifest, {"action": "answer", "target": "finished", "said": "yes", "seen": seen})
    assert "completed" not in _states(loaded_manifest).values()


# ---------------------------------------------------------------------------
# Writing: what an ask may hold, retries, who counts
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(("agreed", "message"), [
    ({"replace": ["feedbeef"]}, "names no record"),
    ({"close": ["nowhere"]}, "no such task"),
    ({"rest": "nowhere"}, "no task at work"),
    ({"close": ["alpha"], "rest": "demo"}, "one of replace, close and rest"),
    ({"by": "feedbeef", "close": ["alpha"]}, "by goes with replace"),
])
def test_an_ask_that_could_change_nothing_is_refused(loaded_manifest, agreed, message) -> None:
    _task(loaded_manifest, "alpha")
    with pytest.raises(ValueError, match=message):
        _record(loaded_manifest, "A question", ask={**ASK, "if_agreed": agreed})
    assert _rows(loaded_manifest) == {}


def test_an_ask_about_a_record_that_holds_a_fact_is_refused(loaded_manifest) -> None:
    held = _record(loaded_manifest, "Seven copies", fact={"slot": "backup.daily", "value": "7", "kind": "decision"})
    with pytest.raises(ValueError, match="backup.daily"):
        _record(loaded_manifest, "Nine copies", ask={**ASK, "if_agreed": {"replace": [held]}})


def test_the_newer_record_is_the_one_that_replaces(loaded_manifest) -> None:
    old, new = _record(loaded_manifest, "First"), _record(loaded_manifest, "Second")
    with pytest.raises(ValueError, match="not older"):
        _record(loaded_manifest, "A question", ask={**ASK, "if_agreed": {"replace": [new], "by": old}})


def test_a_retry_after_the_answer_returns_the_first_record(loaded_manifest) -> None:
    old, new, _asked = _odds(loaded_manifest)
    other = _record(loaded_manifest, "Three people check the quality")
    ask = {"question": "Which one?", "suggest": "This", "if_agreed": {"replace": [other]}}
    first = _record(loaded_manifest, "One person checks", ask=ask, request_id="ask-1")
    _say(loaded_manifest, first)
    assert _record(loaded_manifest, "One person checks", ask=ask, request_id="ask-1") == first
    with pytest.raises(ValueError, match="different input"):
        _record(loaded_manifest, "One person checks", ask={**ask, "suggest": "That"}, request_id="ask-1")


def test_an_answer_sent_twice_is_given_once(loaded_manifest) -> None:
    asked = _record(loaded_manifest, "The export takes 200 GB", ask=ASK)
    first = _say(loaded_manifest, asked, request_id="answer-1")
    again = edits.take(loaded_manifest, {"action": "answer", "target": asked, "said": "yes", "request_id": "answer-1"})
    assert again["replayed"] and again["event_id"] == first["event_id"]
    with pytest.raises(LookupError):
        edits.take(loaded_manifest, {"action": "answer", "target": asked, "said": "no", "request_id": "answer-2"})


def test_an_agent_cannot_answer_for_the_operator(loaded_manifest) -> None:
    asked = _record(loaded_manifest, "The export takes 200 GB", ask=ASK)
    _record(loaded_manifest, "Answered", category="curation", curation={"action": "answer", "target": asked, "said": "yes"})
    assert asked in _rows(loaded_manifest)


def test_a_malformed_answer_in_the_history_is_passed_over(loaded_manifest) -> None:
    _task(loaded_manifest, "alpha")
    for action in ({"action": "answer"}, {"action": "answer", "target": 7, "said": "yes"},
                   {"action": "answer", "target": "x", "said": "yes", "tasks": "all", "replaces": [["a"]], "state": "gone"}):
        service.record_event(loaded_manifest, {"agent": "operator", "agent_source": "explicit", "category": "curation",
                                               "domain": "global", "text": json.dumps(action), "curation": action},
                             append_compat=False, source_kind=curation.SOURCE_KIND)
    assert _states(loaded_manifest)["demo/alpha"] == "active" and _rows(loaded_manifest) == {}


def test_likely_secrets_do_not_reach_the_page(loaded_manifest) -> None:
    token = "ghp_" + "a1B2" * 9
    _record(loaded_manifest, f"The token is {token}", ask={"question": f"Revoke {token}?", "suggest": "Revoke"})
    assert token not in json.dumps(_page(loaded_manifest))


def test_the_language_of_the_page_comes_from_the_manifest(loaded_manifest) -> None:
    assert _page(loaded_manifest)["language"] == "en"
    loaded_manifest.setdefault("settings", {})["language"] = "ru"
    assert _page(loaded_manifest)["language"] == "ru"
