"""What waits for the operator, on one page: each question with an answer ready, and one press that settles it.

Two kinds of rows. A record that asks (``asks``): an agent found two records at
odds, or needs a word of the operator. And two rules that need no agent,
because the memory itself shows them: a project where every open task has been
silent for a month, and tasks whose last checkpoint left nothing to do. Nothing
is guessed from likeness: measured against facts checked by hand, neither the
age of a record nor the closeness of newer ones tells an outdated one.

A sleeping task is no question by itself, so the page is empty most of the time.

One answer is one event by the operator, and it holds whatever the answer
changed: the links, the tasks closed. Taking it back hides that event, and all
of it is as before. What the page cannot do itself (delete a file, publish) is
only recorded, as a decision on the task that asked, for the agent that does it.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
import hashlib
import json
from pathlib import Path
import sqlite3
from typing import Any

from . import asks, curation, links
from .curation import OPERATOR, SOURCE_KIND, Answer, Marks, operator_config
from .identity import Registry, fold
from .memory import CLOSED_TASK_STATUSES, OPEN_TASK_STATES, task_states
from .redaction import redact
from .store import config_from_manifest, open_connection, set_event_memory_guard, utc_now

UI_DIR = Path(__file__).resolve().parent / "ui" / "waiting"
WRITTEN_BY = "max_chronicle.waiting.answer"
GUARD_SOURCE = "operator_unanswered"
SILENT_DAYS = 30  # of a whole project before the page offers to close its tasks
SILENT_TASKS = 3  # a project with fewer shares one row with the others like it
FINISHED_DAYS = 1  # a checkpoint with nothing left to do may be followed by one that says completed
LATER_DAYS = 14
ANSWERED_DAYS = 14
ANSWERED_ROWS = 20
TASK_NAMES = 12  # listed under a row; the count says how many there are
LINE_CHARS = 280
SILENT, SILENT_FEW, FINISHED = "silent:", "silent", "finished"


@dataclass
class Row:
    """One question of the page.

    ``section`` is where it stands: ``answer`` (a word is needed), ``differ``
    (records at odds) or ``close`` (tasks to close or put to rest). ``tasks``
    are the tasks a yes changes, to ``state``; ``replaces`` the links it draws.
    """

    key: str
    section: str
    rule: str  # ask, silent, silent_few or finished: what the page's own words depend on
    ask: sqlite3.Row | None = None
    words: dict[str, Any] = field(default_factory=dict)
    replaces: tuple[tuple[str, str], ...] = ()
    tasks: list[dict[str, Any]] = field(default_factory=list)
    state: str | None = None
    project: str | None = None

    @property
    def settles(self) -> bool:
        """Whether a yes changes the memory by itself, and is not only recorded."""
        return self.rule != "ask" or bool(self.words.get("if_agreed"))

    def seen(self) -> str:
        """What the reader had before them: an answer given to other tasks than these is refused."""
        named = sorted(f"{task['project']}/{fold(task['task_id'])}" for task in self.tasks)
        return hashlib.sha256("\n".join(named).encode()).hexdigest()[:16]


def _stamp(moment: datetime) -> str:
    return moment.strftime("%Y-%m-%dT%H:%M:%SZ")


def _holds(answer: Answer, now: datetime) -> bool:
    """Whether *answer* still stands: one that put the question off does until its day."""
    return answer.said != "later" or (answer.until or "") > _stamp(now)


def _asking(connection: sqlite3.Connection) -> list[sqlite3.Row]:
    return connection.execute(
        """SELECT e.rowid AS seq, e.id, e.recorded_at_utc, e.actor, e.project, e.task_id, e.domain, e.text, e.why,
                  json_extract(e.payload_json, '$.ask') AS ask
        FROM events e WHERE e.visibility != 'raw_only' AND json_type(e.payload_json, '$.ask') = 'object'
        ORDER BY e.rowid""").fetchall()


def _from_ask(row: sqlite3.Row, marks: Marks, tasks: dict, identities: Registry) -> Row | None:
    """The row of a record that asks; None once nothing is left of the question."""
    key, words = f"event:{row['id']}", json.loads(row["ask"])
    agreed, project = words.get("if_agreed") or {}, identities.project(row["project"])
    if marks.outdated(key):
        return None
    found = Row(key, "answer", "ask", ask=row, words=words, project=project)
    if agreed.get("replace"):
        by = agreed.get("by") or key
        found.section = "differ"
        found.replaces = tuple((by, old) for old in agreed["replace"] if not marks.outdated(old))
        return found if found.replaces and not marks.outdated(by) else None
    if agreed.get("close") or agreed.get("rest"):
        found.section = "close"
        found.state = "completed" if agreed.get("close") else "dormant"
        if agreed.get("close"):
            named = [asks.find_task(name, None, tasks, identities) for name in agreed["close"]]
            found.tasks = [task for task in named if task and task["state"] not in CLOSED_TASK_STATUSES]
        else:
            rest = identities.project(agreed["rest"])
            found.tasks = [task for task in tasks.values() if task["project"] == rest and task["state"] in OPEN_TASK_STATES]
        return found if found.tasks else None
    task = tasks.get((project, fold(row["task_id"]))) if row["task_id"] else None
    return None if task and task["state"] in CLOSED_TASK_STATUSES else found


def _left_nothing(connection: sqlite3.Connection, task: dict[str, Any]) -> bool:
    if task["next_steps"]:
        return False
    row = connection.execute(
        """SELECT json_array_length(payload_json, '$.checkpoint.open_questions') FROM event_observations
        WHERE event_id = ? AND json_type(payload_json, '$.checkpoint') = 'object' ORDER BY seq DESC LIMIT 1""",
        (task["event_id"],)).fetchone()
    return not (row and row[0])


def _from_rules(connection: sqlite3.Connection, states: list[dict], spoken_for: set, marks: Marks, identities: Registry,
                now: datetime) -> list[Row]:
    """The rows the memory shows by itself, without the tasks *spoken_for* by a record that asks."""
    kept: dict[tuple[str, str | None, str], Answer] = {}  # a rule and a task -> what the operator said to it last
    for answer in marks.answers:
        rule = SILENT_FEW if answer.key.startswith(SILENT) else answer.key  # a project moves between the two rows
        for project, task_id in answer.tasks:
            kept[rule, identities.project(project), fold(task_id)] = answer

    def open_for(rule: str, task: dict) -> bool:
        said = kept.get((rule, task["project"], fold(task["task_id"])))
        # An answer holds while the task stays as it was: one that woke since is asked about anew.
        return said is None or not _holds(said, now) or task["last_activity_utc"] > said.when

    silent_since, done_since = _stamp(now - timedelta(days=SILENT_DAYS)), _stamp(now - timedelta(days=FINISHED_DAYS))
    projects: dict[str | None, list[dict]] = {}
    for task in states:
        if task["state"] not in CLOSED_TASK_STATUSES:
            projects.setdefault(task["project"], []).append(task)
    rows, few, quiet = [], [], set()
    for project, tasks in projects.items():
        if any(task["last_activity_utc"] >= silent_since for task in tasks):
            continue
        quiet.add(project)
        left = [task for task in tasks if (task["project"], fold(task["task_id"])) not in spoken_for and open_for(SILENT_FEW, task)]
        if len(left) >= SILENT_TASKS:
            rows.append(Row(f"{SILENT}{project}", "close", "silent", tasks=left, state="cancelled", project=project))
        else:
            few += left
    rows.sort(key=lambda row: -len(row.tasks))
    if few:
        rows.append(Row(SILENT_FEW, "close", "silent_few", tasks=few, state="cancelled"))
    finished = [task for project, tasks in projects.items() if project not in quiet for task in tasks
                if task["last_activity_utc"] < done_since and (task["project"], fold(task["task_id"])) not in spoken_for
                and open_for(FINISHED, task) and _left_nothing(connection, task)]
    if finished:
        rows.insert(0, Row(FINISHED, "close", "finished", tasks=finished, state="completed"))
    return rows


def _rows(connection: sqlite3.Connection, identities: Registry, now: datetime) -> tuple[list[Row], list[dict], Marks]:
    states = task_states(connection, identities, now=now)
    marks = curation.marks(connection)
    said = {answer.key: answer for answer in marks.answers}  # the last word on each question
    tasks = asks.by_name(states, identities)
    asking = [row for row in _asking(connection)
              if (answer := said.get(f"event:{row['id']}")) is None or not _holds(answer, now)]
    rows = [found for row in asking if (found := _from_ask(row, marks, tasks, identities)) is not None]
    spoken_for = {(task["project"], fold(task["task_id"])) for row in rows for task in row.tasks}
    order = {"answer": 0, "differ": 1, "close": 2}
    rows += _from_rules(connection, states, spoken_for, marks, identities, now)
    return sorted(rows, key=lambda row: order[row.section]), states, marks


def _plain(text: str | None, limit: int = LINE_CHARS) -> str | None:
    """What an agent wrote, for a person: without likely secrets, on one line, cut to *limit*."""
    flat = " ".join(redact(text or "").text.split())
    return (flat if len(flat) <= limit else flat[: limit - 1].rstrip() + "…") or None


def _label(words: dict[str, Any], said: str) -> str | None:
    """The answer in its author's words. Of two records at odds the other answer is that the older one holds."""
    other = "old" if (words.get("if_agreed") or {}).get("replace") else "no"
    return words.get("suggest") if said == "yes" else words.get("other") if said == other else None


def _record(connection: sqlite3.Connection, target: str) -> sqlite3.Row | None:
    return connection.execute("SELECT recorded_at_utc, text FROM events WHERE id = ?", (target.partition(":")[2],)).fetchone()


def _side(connection: sqlite3.Connection, target: str, said: str | None, *, asks: bool = False) -> dict[str, Any]:
    """One of two records at odds; the day of one that *asks* is the day of the question, not of what holds."""
    row = _record(connection, target)
    return {"when": row["recorded_at_utc"] if row and not asks else None, "text": _plain(said or (row["text"] if row else None))}


def _public(connection: sqlite3.Connection, row: Row) -> dict[str, Any]:
    """A row as the page gets it."""
    view: dict[str, Any] = {"key": row.key, "section": row.section, "rule": row.rule, "settles": row.settles, "seen": row.seen(),
                            "project": row.project, "state": row.state}
    if row.ask is not None:
        words = row.words
        view |= {"question": _plain(words["question"]), "suggest": _plain(words["suggest"]), "other": _plain(words.get("other")),
                 "why": _plain(row.ask["why"] or row.ask["text"], 600), "agent": row.ask["actor"], "when": row.ask["recorded_at_utc"],
                 "sources": [{"id": row.key, "when": row.ask["recorded_at_utc"], "asks": True}]}
        if row.ask["task_id"] and not row.settles:
            view["task"] = {"project": row.project, "task_id": row.ask["task_id"]}
        if row.replaces:
            by, olds = row.replaces[0][0], [old for _, old in row.replaces]
            view |= {"was": _side(connection, olds[0], words.get("was")), "now": _side(connection, by, words.get("now"), asks=by == row.key)}
            view["sources"] = [{"id": one, "when": _side(connection, one, None)["when"]} for one in (*olds, by) if one != row.key
                               ] + view["sources"]
    if row.tasks:
        latest = max(task["last_activity_utc"] for task in row.tasks)
        view["tasks"] = {
            "count": len(row.tasks), "last": latest, "projects": len({task["project"] for task in row.tasks}),
            "names": [{"project": task["project"], "task_id": task["task_id"]} for task in row.tasks[:TASK_NAMES]],
            "work": sum(task["state"] in OPEN_TASK_STATES for task in row.tasks),
            "asleep": sum(task["state"] == "dormant" for task in row.tasks)}
    return view


def _answered(connection: sqlite3.Connection, marks: Marks, now: datetime) -> list[dict[str, Any]]:
    """What the operator answered lately, latest first, each to be taken back."""
    since = _stamp(now - timedelta(days=ANSWERED_DAYS))
    lately = [answer for answer in marks.answers if answer.mark.since >= since]
    view = []
    for answer in reversed(lately[-ANSWERED_ROWS:]):
        asked = connection.execute("SELECT json_extract(payload_json, '$.ask') FROM events WHERE id = ?",
                                   (answer.key.partition(":")[2],)).fetchone() if answer.key.startswith("event:") else None
        words = json.loads(asked[0]) if asked and asked[0] else {}
        label = _label(words, answer.said) if words else None
        view.append({"event": f"event:{answer.mark.event_id}", "key": answer.key, "said": answer.said, "when": answer.mark.since,
                     "question": _plain(words.get("question")), "label": _plain(label), "tasks": len(answer.tasks),
                     "state": answer.state})
    return view


def payload(manifest: dict[str, Any], *, now: datetime | None = None) -> dict[str, Any]:
    """Everything the page shows."""
    from .brief import _read_only  # noqa: PLC0415 - the brief imports the memory this module reads

    now = now or datetime.now(timezone.utc)
    config = config_from_manifest(manifest)
    view: dict[str, Any] = {"language": str(manifest.get("settings", {}).get("language") or "en")}
    if not config.db_path.exists():  # a fresh installation: nothing recorded, nothing created
        return view | {"tasks": {"work": 0, "asleep": 0}, "rows": [], "answered": []}
    with _read_only(config) as connection:
        connection.execute("BEGIN")  # the rows and the counts from one moment
        rows, states, marks = _rows(connection, config.identities, now)
        view |= {
            "tasks": {"work": sum(task["state"] in OPEN_TASK_STATES for task in states),
                      "asleep": sum(task["state"] == "dormant" for task in states)},
            "rows": [_public(connection, row) for row in rows],
            "answered": _answered(connection, marks, now),
        }
        connection.rollback()
    return view


def count(connection: sqlite3.Connection, identities: Registry) -> int:
    return len(_rows(connection, identities, datetime.now(timezone.utc))[0])


# ---------------------------------------------------------------------------
# The operator's answer
# ---------------------------------------------------------------------------


def _made(connection: sqlite3.Connection, request_id: str | None, key: str, said: str) -> str | None:
    """The answer a request has given already, when it is sent again."""
    row = connection.execute(
        "SELECT event_id FROM event_observations WHERE request_id = ? AND json_extract(payload_json, '$.curation.target') = ? "
        "AND json_extract(payload_json, '$.curation.said') = ?", (request_id, key, said)).fetchone() if request_id else None
    return row[0] if row else None


def _text(row: Row, said: str) -> str:
    """The answer in the words of the history. One that an agent carries out begins with it: a brief cuts long lines."""
    if row.ask is not None and not row.settles and said != "later":
        answer = _label(row.words, said) or "No, leave it as it is"
        return f"The operator's answer: {answer}. The question: “{row.words['question']}” ({row.key})."
    asked = f"“{row.words['question']}” ({row.key})" if row.ask is not None else {
        "silent": f"the {len(row.tasks)} silent tasks of {row.project}", "silent_few": f"{len(row.tasks)} tasks of silent projects",
        "finished": f"{len(row.tasks)} tasks with nothing left to do"}[row.rule]
    if said != "yes":
        return {"old": f"Waiting page: the older record holds, to {asked}.", "no": f"Waiting page: left as it is, {asked}.",
                "later": f"Waiting page: put off for {LATER_DAYS} days, {asked}."}[said]
    did = {"completed": "closed as finished", "cancelled": "closed", "dormant": "put to rest"}
    return f"Waiting page: agreed to {asked}" + (f"; {len(row.tasks)} tasks {did[row.state]}." if row.state else ".")


def answer(manifest: dict[str, Any], *, key: str, said: str, seen: Any = None, request_id: str | None = None,
           defer_embedding: bool = False) -> dict[str, Any]:
    """Record what the operator said to the question *key*, and with it what the answer changes.

    A ValueError is a malformed request, a LookupError a question that no longer
    waits, a PermissionError one that is about something else by now.
    """
    from .service import record_event  # noqa: PLC0415 - the service imports what this module reads

    if said not in curation.ANSWERS:
        raise ValueError(f"an answer is one of {', '.join(curation.ANSWERS)}")
    config = operator_config(manifest)

    def waiting(connection: sqlite3.Connection) -> Row:
        row = next((row for row in _rows(connection, config.identities, now)[0] if row.key == key), None)
        if row is None:
            raise LookupError("this question no longer waits: load the page again")
        if row.tasks and seen != row.seen():
            raise PermissionError("the tasks have changed since the page was loaded: look again")
        if said == "old" and not row.replaces:
            raise ValueError("only a question about two records can be answered with the older one")
        if said == "yes":
            for _, old in row.replaces:
                if (held := links.held_fact(connection, old)) is not None:
                    raise PermissionError(f"{old} holds the current fact {held['slot_key']}: correct that record in the Atlas instead")
        return row

    now = datetime.now(timezone.utc)
    with open_connection(config) as connection:
        if (made := _made(connection, request_id, key, said)) is not None:  # the reply was lost on its way to the page
            return {"status": "done", "key": key, "event_id": made, "record": f"event:{made}", "replayed": True}
        row = waiting(connection)
        before = {one.mark.event_id for one in curation.marks(connection).answers if one.key == key}
    told = row.ask is not None and not row.settles and said != "later"  # an agent carries it out: a decision on its task
    action: dict[str, Any] = {"action": "answer", "target": key, "said": said,
                              "tasks": [[task["project"], task["task_id"]] for task in row.tasks]}
    if said == "yes":
        action |= {"replaces": [list(pair) for pair in row.replaces], "state": row.state}
    elif said == "old":
        action["stale"] = [row.replaces[0][0]]
    elif said == "later":
        action["until"] = _stamp(now + timedelta(days=LATER_DAYS))

    def within(connection: sqlite3.Connection, stored: dict[str, Any]) -> None:
        # Again under the write lock: another page or agent may have settled it since.
        given = {one.mark.event_id for one in curation.marks(connection, without=stored["id"]).answers if one.key == key}
        if given - before:
            raise LookupError("this question has been answered since: load the page again")
        for _, old in row.replaces if said == "yes" else ():
            if links.held_fact(connection, old) is not None:
                raise PermissionError(f"{old} has been given a current fact since")

    stored = record_event(
        manifest,
        {"agent": OPERATOR, "agent_source": "explicit", "category": "decision" if told else curation.CATEGORY,
         "domain": row.ask["domain"] if row.ask is not None else "global", "project": row.project,
         "task_id": row.ask["task_id"] if told and row.ask is not None else None,
         "text": _text(row, said), "because_of": [key] if told else None, "curation": action, "request_id": request_id},
        dedupe=False, hash_dedupe=False, append_compat=False,
        source_kind=SOURCE_KIND, imported_from=WRITTEN_BY, defer_embedding=defer_embedding, within=within)
    return {"status": "done", "key": key, "event_id": stored["id"], "record": f"event:{stored['id']}",
            "replayed": stored.get("chronicle_status") != "stored"}


def unanswer(manifest: dict[str, Any], *, target: str, request_id: str | None = None,
             defer_embedding: bool = False) -> dict[str, Any]:
    """Take back the answer *target*: what it changed is as before, and the question waits again."""
    from .service import MEMORY_GUARD_VERSION, record_event  # noqa: PLC0415

    config = operator_config(manifest)

    def given(connection: sqlite3.Connection) -> Answer | None:
        return next((one for one in curation.marks(connection).answers if f"event:{one.mark.event_id}" == target), None)

    with open_connection(config) as connection:
        if (found := given(connection)) is None:
            known = connection.execute("SELECT 1 FROM events WHERE id = ? AND json_extract(payload_json, '$.curation.action') = 'answer'",
                                       (target.partition(":")[2],)).fetchone()
            if known:  # taken back already: a second press, or a reply that was lost
                return {"status": "unchanged", "target": target}
            raise LookupError(f"{target} is not an answer given on the page of what waits")

    def within(connection: sqlite3.Connection, _stored: dict[str, Any]) -> None:
        if given(connection) is None:
            raise LookupError(f"{target} has been taken back since")
        set_event_memory_guard(connection, target.partition(":")[2], {
            "version": MEMORY_GUARD_VERSION, "verdict": "local_only", "visibility": "raw_only", "score": 2,
            "signals": [{"name": GUARD_SOURCE, "kind": "risk", "weight": 2}], "source": GUARD_SOURCE,
            "reason": f"An answer to {found.key}, taken back by the operator.", "evaluated_at_utc": utc_now()})

    stored = record_event(
        manifest,
        {"agent": OPERATOR, "agent_source": "explicit", "category": curation.CATEGORY, "domain": "global",
         "text": f"Waiting page: the answer {target} to {found.key} taken back.",
         "curation": {"action": "unanswer", "target": target}, "request_id": request_id},
        dedupe=False, hash_dedupe=False, append_compat=False,
        source_kind=SOURCE_KIND, imported_from=WRITTEN_BY, defer_embedding=defer_embedding, within=within)
    return {"status": "done", "target": target, "event_id": stored["id"], "replayed": stored.get("chronicle_status") != "stored"}


def standing(event: dict[str, Any], marks: Marks) -> dict[str, Any]:
    """What became of the question a record asks, for ``get_memory``: the answer, or that it waits."""
    if not event.get("ask"):
        return {}
    said = [one for one in marks.answers if one.key == event["id"] and one.said != "later"]
    if not said:
        return {"answer": "waits for the operator"}
    label = _label(event["ask"], said[-1].said) or {"no": "no, leave it as it is", "old": "the older record holds"}.get(said[-1].said)
    return {"answer": {"said": label, "since": said[-1].mark.since, "event": f"event:{said[-1].mark.event_id}"}}
