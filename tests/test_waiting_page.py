"""The page of what waits, run under node: what it says in each language, and what its buttons do."""

from __future__ import annotations

import json
from pathlib import Path
import re
import shutil
import subprocess
from typing import Any, Callable

import pytest

from max_chronicle import waiting

TASKS = {"count": 3, "last": "2026-10-02T00:38:13Z", "projects": 1, "work": 0, "asleep": 3,
         "names": [{"project": "old", "task_id": "one"}, {"project": "old", "task_id": "two"}]}
ASKED = {"key": "event:a", "section": "answer", "rule": "ask", "settles": False, "seen": "s1", "project": "demo", "state": None,
         "question": "Delete the export?", "suggest": "Delete it", "other": "Keep it", "why": "Nobody read it", "agent": "glm",
         "when": "2026-12-28T10:00:00Z", "sources": [{"id": "event:a", "when": "2026-12-28T10:00:00Z", "asks": True}],
         "task": {"project": "demo", "task_id": "disk"}}
ODDS = {"key": "event:b", "section": "differ", "rule": "ask", "settles": True, "seen": "s2", "project": "demo", "state": None,
        "question": "Who checks?", "suggest": "The manager", "other": "The two of them", "why": None, "agent": "codex", "when": "2026-12-28T10:00:00Z",
        "was": {"when": "2026-12-12T10:00:00Z", "text": "Two people"}, "now": {"when": None, "text": "The manager alone"},
        "sources": [{"id": "event:o", "when": "2026-12-12T10:00:00Z"}]}
SILENT = {"key": "silent:old", "section": "close", "rule": "silent", "settles": True, "seen": "s3", "project": "old",
          "state": "cancelled", "tasks": TASKS}

# A memory of three questions that forgets the ones answered and remembers what was said.
MEMORY = """
import { openPage } from "./waiting_fake_page.mjs";
const rows = %s, language = %s, enabled = %s;
const answered = new Map(); let refuse = null;
const memory = {
  page: () => ({ language, tasks: { work: 5 - answered.size, asleep: 9 }, actions: { enabled, token: enabled ? "secret" : null },
    rows: rows.filter((row) => ![...answered.values()].some((one) => one.key === row.key)), answered: [...answered.values()].reverse() }),
  act: (fields) => {
    if (refuse) return refuse;
    if (fields.action === "unanswer") { answered.delete(fields.target); return { status: "done" }; }
    const event = `event:answer-${fields.target}`, row = rows.find((one) => one.key === fields.target);
    answered.set(event, { event, key: fields.target, said: fields.said, when: "2026-12-28T12:00:00Z", question: row.question ?? null,
                          label: fields.said === "yes" ? row.suggest ?? null : row.other ?? null, tasks: row.tasks?.count ?? 0, state: fields.said === "yes" ? row.state : null });
    return { status: "done", key: fields.target, record: event };
  },
};
const page = await openPage(memory);
"""


@pytest.fixture()
def run(tmp_path) -> Callable[[str], Any]:
    node = shutil.which("node")
    if node is None:
        pytest.skip("node is not installed")
    for source in waiting.UI_DIR.glob("*.js"):
        text = re.sub(r'(from\s+"\./[\w.]+)\.js"', r'\1.mjs"', source.read_text(encoding="utf-8"))
        (tmp_path / f"{source.stem}.mjs").write_text(text, encoding="utf-8")
    shutil.copy(Path(__file__).with_name("waiting_fake_page.mjs"), tmp_path / "waiting_fake_page.mjs")

    def run_script(script: str) -> Any:
        (tmp_path / "script.mjs").write_text(script, encoding="utf-8")
        result = subprocess.run([node, "script.mjs"], cwd=tmp_path, capture_output=True, text=True, timeout=60)
        assert result.returncode == 0, result.stderr
        return json.loads(result.stdout)

    return run_script


@pytest.fixture()
def page(run) -> Callable[..., Any]:
    def on_page(script: str, *, rows: list[dict] | None = None, language: str = "en", enabled: bool = True) -> Any:
        rows = [ASKED, ODDS, SILENT] if rows is None else rows
        return run(MEMORY % (json.dumps(rows), json.dumps(language), json.dumps(enabled)) + script)
    return on_page


def test_every_row_shows_its_question_and_the_suggested_answer_first(page) -> None:
    seen = page("""console.log(JSON.stringify({ text: page.text(), nav: page.nav(), title: page.document.title, buttons: page.buttons(),
                   questions: page.texts("question"), pair: page.texts("pair"), main: page.texts("main") }))""")
    assert seen["questions"] == ["Delete the export?", "Who checks?", "old: 3 tasks, silent since 2 October"]
    assert seen["main"] == ["Agree to the memory edits: 2", "Delete it", "The manager", "Close all"]
    assert seen["pair"] == ["Before · 12 DecemberTwo peopleNowThe manager alone"]
    assert seen["buttons"][1:] == ["Delete it", "Keep it", "Later", "The manager", "The two of them", "Both hold", "Later",
                                   "Close all", "Leave", "Later"]
    assert "3 decisions" in seen["text"] and "5 tasks at work, 9 asleep." in seen["text"]
    assert "and 1 more" in seen["text"] and "asked by glm, 28 December" in seen["text"]
    assert seen["nav"].endswith("Waiting for you3") and seen["title"] == "Waiting for you · Chronicle"


def test_an_answer_is_sent_once_and_leaves_a_way_back(page) -> None:
    seen = page("""
        await page.press("Delete it");
        const after = { done: page.texts("done"), sent: page.sent.length, nav: page.nav(), focus: page.document.activeElement.textContent, status: page.status(), sum: page.texts("sum") };
        await page.press("Undo", "Delete the export?");
        console.log(JSON.stringify({ after, sent: page.sent, done: page.texts("done"), focus: page.document.activeElement.textContent, nav: page.nav() }))""")
    line = "Delete the export? Delete it. Recorded for the agent that carries it out."
    assert seen["after"] == {"done": [line + "Undo"], "sent": 1, "nav": "OverviewFactsSearchAtlasWaiting for you2", "focus": "Undo",
                             "status": line, "sum": ["4 tasks at work, 5 before, 9 asleep."]}
    first, second = seen["sent"]
    assert first["url"] == "/ui/api/atlas/action" and first["headers"]["x-chronicle-token"] == "secret"
    assert {key: first["body"][key] for key in ("action", "target", "said", "seen")} == {
        "action": "answer", "target": "event:a", "said": "yes", "seen": "s1"}
    assert (second["body"]["action"], second["body"]["target"]) == ("unanswer", "event:answer-event:a")
    assert first["body"]["request_id"] != second["body"]["request_id"]
    assert seen["done"] == [] and seen["focus"] == "Delete it" and seen["nav"].endswith("3")


def test_agreeing_to_all_leaves_out_what_an_agent_has_to_carry_out(page) -> None:
    seen = page("""
        await page.press("Agree to the memory edits: 2");
        console.log(JSON.stringify({ said: page.sent.map((one) => [one.body.target, one.body.said]), done: page.texts("done"), questions: page.texts("question") }))""")
    assert seen["said"] == [["event:b", "yes"], ["silent:old", "yes"]]
    assert seen["done"] == ["Who checks? The manager. Agents get the new record from now on.Undo", "old: 3 tasks closed.Undo"]
    assert seen["questions"] == ["Delete the export?"]


def test_the_other_answer_of_two_records_is_that_the_older_one_holds(page) -> None:
    seen = page("""
        await page.press("The two of them");
        const named = page.texts("done");
        await page.press("Undo", "Who checks?");
        await page.press("Both hold");
        console.log(JSON.stringify({ named, both: page.texts("done"), said: page.sent.map((one) => one.body.said ?? null) }))""")
    assert seen == {"named": ["Who checks? The two of them.Undo"], "both": ["Who checks? Both hold.Undo"], "said": ["old", None, "no"]}


def test_a_refused_answer_says_why_in_its_row(page) -> None:
    seen = page("""
        refuse = { refused: 409, error: "the tasks have changed since the page was loaded: look again" };
        await page.press("Close all");
        const failed = { failures: page.texts("failure"), questions: page.texts("question").length, usable: !page.kind("btn").some((one) => one.disabled) };
        refuse = null;
        await page.press("Close all");
        console.log(JSON.stringify({ failed, failures: page.texts("failure"), done: page.texts("done") }))""")
    assert seen["failed"] == {"failures": ["the tasks have changed since the page was loaded: look again"], "questions": 3, "usable": True}
    assert seen["failures"] == [] and seen["done"] == ["old: 3 tasks closed.Undo"]


def test_a_question_settled_elsewhere_leaves_the_list_with_the_next_answer(page) -> None:
    assert page("""
        rows.splice(1, 1);
        await page.press("Later", "Delete the export?");
        console.log(JSON.stringify(page.texts("question")))""") == ["old: 3 tasks, silent since 2 October"]


def test_answers_given_before_can_be_taken_back(page) -> None:
    seen = page("""
        const earlier = { event: "event:x", key: "event:q", said: "no", when: "2026-12-20T10:00:00Z", question: "Publish?", label: null, tasks: 0, state: null };
        answered.set("event:x", earlier);
        await page.press("Later", "Delete the export?");
        const listed = page.texts("answered");
        await page.press("Undo", ""); // the first Undo on the page belongs to the row just answered
        console.log(JSON.stringify({ listed, still: page.texts("answered") }))""")
    assert seen["listed"] == ["Answered in the last two weeks: 120 December · Publish? Leave.Undo"] == seen["still"]


def test_an_empty_page_and_a_read_only_one_offer_nothing(page) -> None:
    empty = page("console.log(JSON.stringify([page.text(), page.nav(), page.buttons()]))", rows=[])
    assert empty[0].startswith("Nothing waits") and empty[1].endswith("Waiting for you") and empty[2] == []


def test_a_read_only_server_shows_the_questions_without_buttons(page) -> None:
    text, buttons = page("console.log(JSON.stringify([page.text(), page.buttons()]))", enabled=False)
    assert "Who checks?" in text and "read-only" in text and buttons == []


def test_the_page_speaks_russian_with_its_forms(run) -> None:
    said = run("""
        import { Words } from "./words.mjs";
        const words = new Words("ru"), tasks = (count) => ({ count, last: "2026-10-02T12:00:00Z", projects: 1, names: [], work: 0, asleep: 0 });
        const row = (rule, count, more = {}) => ({ key: rule, section: "close", rule, settles: true, seen: "", project: null, state: "completed", tasks: tasks(count), ...more });
        const now = Date.parse("2026-12-28T12:00:00Z");
        console.log(JSON.stringify([
          [1, 2, 5, 11, 41].map((n) => words.question(row("finished", n))),
          words.question(row("silent", 262, { project: "old" })),
          words.outcome(row("silent", 191, { project: "old", state: "cancelled" }), "yes"),
          words.outcome(row("ask", 127, { question: "Проект на паузе", suggest: "Усыпить", state: "dormant" }), "yes"),
          words.outcome(row("finished", 6), "later", now), words.outcome(row("finished", 6), "no"),
          words.sum({ work: 1, asleep: 151 }, { work: 149, asleep: 151 }),
          new Words("fr").code, new Words("RU-ru").code]))""")
    assert said[0] == ["1 задача закончена, но числится открытой", "2 задачи закончены, но числятся открытыми",
                       "5 задач закончены, но числятся открытыми", "11 задач закончены, но числятся открытыми",
                       "41 задача закончена, но числится открытой"]
    assert said[1:] == ["old: 262 задачи молчат с 2 октября", "old: закрыта 191 задача.", "Проект на паузе. Уснули 127 задач.",
                        "6 задач закончены, но числятся открытыми. Спрошу снова 11 января.",
                        "6 задач закончены, но числятся открытыми. Оставить.", "В работе 1 задача вместо 149, спит 151.", "en", "ru"]


def test_both_languages_say_the_same_things(run) -> None:
    english, russian = run("""
        import { Words } from "./words.mjs";
        const shape = (say) => Object.entries(say).map(([key, value]) => [key, typeof value, JSON.stringify(value).match(/\\{\\w+\\}/g)?.sort().filter((one, at, all) => one !== all[at - 1]) ?? []]);
        console.log(JSON.stringify([shape(new Words("en").say), shape(new Words("ru").say)]))""")
    assert english == russian
