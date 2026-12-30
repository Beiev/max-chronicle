"""What the operator writes in the Atlas: a correction, a link between two records, and taking either back.

A correction never rewrites a record. It is a new one by the operator, of the
same kind and on the same task, that replaces the old (``links``): agents get
it first, the old stays in the history and points to it. What the old record
held goes over with it: its current fact, its checkpoint.

Taking a correction back hides the new record as a quarantined one and gives
the old one its fact again. A link is one of the Atlas's own events, as a mark
is, and one more event takes it back.
"""

from __future__ import annotations

import json
import sqlite3
from typing import Any

from . import curation, links
from .curation import OPERATOR, SOURCE_KIND, operator_config, parse_target
from .store import open_connection, set_event_memory_guard, utc_now

WRITTEN_BY = "max_chronicle.atlas.action"
TEXT_CHARS = 20_000  # the longest record written so far is about 15,000
WHY_CHARS = 2000
VALUE_CHARS = 4000  # as FactInput takes it
GUARD_SOURCE = "operator_withdrawn"


def _said(value: Any, name: str, limit: int) -> str:
    text = value.strip() if isinstance(value, str) else ""
    if len(text) > limit:
        raise ValueError(f"{name} is longer than {limit} characters")
    return text


def _event(connection: sqlite3.Connection, target: str) -> sqlite3.Row:
    """The event *target* names, when it is on the map."""
    kind, _, key = parse_target(target).partition(":")
    if kind != "event":
        raise ValueError("a note is a file of the agent that keeps it: it is corrected there")
    row = connection.execute(
        """SELECT e.rowid AS seq, e.id, e.project, e.task_id, e.domain, e.category, e.text, e.why, e.source_kind, e.payload_json
        FROM events e WHERE e.id = ? AND e.visibility != 'raw_only' AND COALESCE(e.category, '') != ?""",
        (key, curation.CATEGORY)).fetchone()
    if row is None:
        raise LookupError(f"{target} is not on the map")
    return row


def _held(connection: sqlite3.Connection, event_id: str) -> sqlite3.Row | None:
    """The current fact an event holds."""
    rows = connection.execute("SELECT id, slot_key, value_key, kind FROM current_facts WHERE event_id = ?",
                              (event_id,)).fetchall()
    if len(rows) > 1:
        raise PermissionError("this record holds more than one current fact: change them by their names")
    return rows[0] if rows else None


def _made(connection: sqlite3.Connection, request_id: str | None, target: str, text: str) -> str | None:
    """The correction a request has made already, when it is asked for again."""
    if not request_id:
        return None
    row = connection.execute(
        "SELECT o.event_id FROM event_observations o WHERE o.request_id = ? AND json_extract(o.payload_json, '$.correction.of') = ? "
        "AND json_extract(o.payload_json, '$.text') = ?", (request_id, target, text)).fetchone()
    return row[0] if row else None


def correct(manifest: dict[str, Any], *, target: str, text: Any, why: Any = None, value: Any = None,
            request_id: str | None = None, defer_embedding: bool = False) -> dict[str, Any]:
    """Put a new record by the operator in the place of the event *target*; *value* is the new value of the fact it holds."""
    from .service import record_event  # noqa: PLC0415 - the service imports what this module writes

    said, reason = _said(text, "text", TEXT_CHARS), _said(why, "why", WHY_CHARS)
    if not said:
        raise ValueError("a correction says what holds now")
    config = operator_config(manifest)
    with open_connection(config) as connection:
        if (made := _made(connection, request_id, target, said)) is not None:  # the answer was lost on its way to the page
            return {"status": "done", "target": target, "event_id": made, "record": f"event:{made}", "replayed": True}
        row = _event(connection, target)
        later = curation.marks(connection).replaced.get(target)
        if later is not None:
            raise PermissionError(f"{target} is replaced already: correct event:{later.by}, which holds instead")
        held = _held(connection, row["id"])
    now_worth = _said(value, "value", VALUE_CHARS) or (held["value_key"] if held else "")
    if said == (row["text"] or "").strip() and (held is None or now_worth == held["value_key"]):
        return {"status": "unchanged", "target": target}
    stored = record_event(
        manifest,
        {
            "agent": OPERATOR, "agent_source": "explicit",
            "category": row["category"] or "note", "domain": row["domain"], "project": row["project"], "task_id": row["task_id"],
            "text": said, "why": reason or None,
            "replaces": [target],
            "checkpoint": (json.loads(row["payload_json"]) or {}).get("checkpoint"),
            "fact": {"slot": held["slot_key"], "value": now_worth, "kind": held["kind"], "supersedes": held["id"]} if held else None,
            "correction": {"of": target},
            "request_id": request_id,
        },
        dedupe=False, hash_dedupe=False, append_compat=False,
        source_kind=SOURCE_KIND, imported_from=WRITTEN_BY, defer_embedding=defer_embedding,
    )
    return {"status": "done", "target": target, "event_id": stored["id"], "record": f"event:{stored['id']}",
            "replayed": stored.get("chronicle_status") != "stored"}


def _give_back(connection: sqlite3.Connection, new_id: str, old_id: str) -> None:
    """Return the fact the corrected record held; refused when the slot has moved on since."""
    taken = connection.execute(
        """SELECT o.id AS old, n.id AS new, o.domain, n.status, n.expired_at_utc FROM facts n
        JOIN fact_supersessions s ON s.new_fact_id = n.id JOIN facts o ON o.id = s.old_fact_id
        WHERE n.event_id = ? AND o.event_id = ?""", (new_id, old_id)).fetchone()
    if taken is None:
        return
    if taken["status"] != "active" or taken["expired_at_utc"] is not None:
        raise PermissionError("the fact has a newer value since: correct that one instead")
    now = utc_now()
    connection.execute("UPDATE facts SET status = 'retired', expired_at_utc = ?, valid_to_utc = ? WHERE id = ?",
                       (now, now, taken["new"]))
    connection.execute("UPDATE facts SET status = 'active', expired_at_utc = NULL, valid_to_utc = NULL, expired_tx_id = NULL "
                       "WHERE id = ?", (taken["old"],))
    connection.execute("DELETE FROM fact_supersessions WHERE old_fact_id = ? AND new_fact_id = ?", (taken["old"], taken["new"]))
    for action, fact, previous in (("retire", taken["new"], None), ("restore", taken["old"], taken["new"])):
        connection.execute(
            "INSERT INTO fact_mutation_log(domain, action, fact_id, previous_fact_id, reason, recorded_at_utc) VALUES (?,?,?,?,?,?)",
            (taken["domain"], action, fact, previous, "a correction taken back in the Atlas", now))


def withdraw(manifest: dict[str, Any], *, target: str, request_id: str | None = None,
             defer_embedding: bool = False) -> dict[str, Any]:
    """Take back the correction *target*: the record it replaced holds again, with its fact."""
    from .service import MEMORY_GUARD_VERSION, record_event  # noqa: PLC0415

    config = operator_config(manifest)
    with open_connection(config) as connection:
        row = _event(connection, target)
        old = (json.loads(row["payload_json"]).get("correction") or {}).get("of")
        if row["source_kind"] != SOURCE_KIND or not isinstance(old, str):
            raise PermissionError(f"{target} is not a correction made in the Atlas")
        if (later := curation.marks(connection).replaced.get(target)) is not None:
            raise PermissionError(f"{target} is replaced by event:{later.by}: take that one back first")

    def within(connection: sqlite3.Connection, _stored: dict[str, Any]) -> None:
        # Again under the write lock: another writer may have replaced or hidden it since.
        current = _event(connection, target)
        if target in curation.marks(connection).replaced:
            raise PermissionError(f"{target} has been replaced since")
        _give_back(connection, current["id"], old.partition(":")[2])
        set_event_memory_guard(connection, current["id"], {
            "version": MEMORY_GUARD_VERSION, "verdict": "local_only", "visibility": "raw_only", "score": 2,
            "signals": [{"name": GUARD_SOURCE, "kind": "risk", "weight": 2}], "source": GUARD_SOURCE,
            "reason": f"A correction of {old}, taken back in the Atlas.", "evaluated_at_utc": utc_now()})

    stored = record_event(
        manifest,
        {"agent": OPERATOR, "agent_source": "explicit", "category": curation.CATEGORY, "domain": row["domain"],
         "project": row["project"], "text": f"Atlas: the correction {target} taken back; {old} holds again.",
         "curation": {"action": "withdraw", "target": target, "of": old}, "request_id": request_id},
        dedupe=False, hash_dedupe=False, append_compat=False,
        source_kind=SOURCE_KIND, imported_from=WRITTEN_BY, defer_embedding=defer_embedding, within=within)
    return {"status": "done", "target": target, "event_id": stored["id"], "record": old,
            "replayed": stored.get("chronicle_status") != "stored"}


def _ends(connection: sqlite3.Connection, target: str, of: str, relation: str) -> sqlite3.Row:
    """The later end of a link the operator may draw, after every check."""
    row = _event(connection, target)
    if of.startswith("note:"):
        if relation == "replaces":
            raise ValueError("a record replaces a record, not a note")
        if connection.execute("SELECT 1 FROM documents WHERE id = ? AND deleted_at_utc IS NULL", (of[5:],)).fetchone() is None:
            raise LookupError(f"{of} is not on the map")
        return row
    earlier = _event(connection, of)
    if earlier["seq"] >= row["seq"]:
        raise ValueError(f"{of} was written after {target}: a record rests on an older one, or replaces it")
    if relation == "replaces" and (held := _held(connection, earlier["id"])) is not None:
        raise PermissionError(f"{of} holds the current fact {held['slot_key']}: correct that record instead")
    return row


def link(manifest: dict[str, Any], *, target: str, of: str, relation: str, draw: bool = True,
         request_id: str | None = None, defer_embedding: bool = False) -> dict[str, Any]:
    """Draw a link from the event *target* to the older record *of*, or take back one drawn before."""
    from .service import record_event  # noqa: PLC0415

    if relation not in links.RELATIONS:
        raise ValueError(f"relation must be one of {', '.join(links.RELATIONS)}")
    target, of = parse_target(target), parse_target(of)
    if target == of:
        raise ValueError("a record is not linked to itself")
    config = operator_config(manifest)
    with open_connection(config) as connection:
        row = _ends(connection, target, of, relation) if draw else _event(connection, target)
        marks = curation.marks(connection)
        if draw:
            standing = any(edge.relation == relation and edge.target == of for edge in links.outward(connection, target, marks))
        else:
            standing = (target, relation, of) not in marks.drawn
        if standing:
            return {"status": "unchanged", "target": target}
    word = {"because_of": "rests on", "replaces": "replaces"}[relation]
    stored = record_event(
        manifest,
        {"agent": OPERATOR, "agent_source": "explicit", "category": curation.CATEGORY, "domain": row["domain"],
         "project": row["project"],
         "text": f"Atlas: {target} {word} {of}." if draw else f"Atlas: the link by which {target} {word} {of} taken back.",
         "curation": {"action": "link" if draw else "unlink", "target": target, "of": of, "relation": relation},
         "request_id": request_id},
        dedupe=False, hash_dedupe=False, append_compat=False,
        source_kind=SOURCE_KIND, imported_from=WRITTEN_BY, defer_embedding=defer_embedding)
    return {"status": "done", "target": target, "event_id": stored["id"], "replayed": stored.get("chronicle_status") != "stored"}


def take(manifest: dict[str, Any], fields: dict[str, Any], *, defer_embedding: bool = False) -> dict[str, Any]:
    """What the page asks for, in one place: an edit of this module, or a mark (``curation.apply_action``).

    A ValueError is a malformed request, a LookupError a record that is not on
    the map, a PermissionError one that may not be changed this way.
    """
    action, target = str(fields.get("action") or ""), fields.get("target")
    request = {"request_id": fields.get("request_id"), "defer_embedding": defer_embedding}
    if action == "correct":
        return correct(manifest, target=parse_target(target), text=fields.get("text"), why=fields.get("why"),
                       value=fields.get("value"), **request)
    if action == "withdraw":
        return withdraw(manifest, target=parse_target(target), **request)
    if action in ("answer", "unanswer"):  # the page of what waits
        from . import waiting  # noqa: PLC0415 - it reads the memory, which validates with what it reads

        if action == "answer":
            return waiting.answer(manifest, key=str(target or ""), said=str(fields.get("said") or ""), seen=fields.get("seen"), **request)
        return waiting.unanswer(manifest, target=parse_target(target), **request)
    if action in ("link", "unlink"):
        return link(manifest, target=parse_target(target), of=parse_target(fields.get("of")),
                    relation=str(fields.get("relation") or ""), draw=action == "link", **request)
    return curation.apply_action(manifest, action=action, target=target, of=fields.get("of"),
                                 why=_said(fields.get("why"), "why", WHY_CHARS) or None, **request)
