"""Links between records: what one rests on, what it puts out of date, and the way back to the reasons.

An author names two relations when recording, by the ids of older records:

- ``because_of``: this record rests on that one. It carries out that decision,
  follows from that finding, or corrects that record in part.
- ``replaces``: that event no longer holds as a whole. Recall ranks it lower and
  points to its replacement; the brief leaves it out of the decisions.

Two more come from what is recorded already, without anyone's effort: a fact
that took the place of another one, and an id that a record's own words name
(``mentions``, read when asked for, so records from before 0.35 have them too).

No link is ever guessed from likeness or from what an author had read: half of
such guesses were wrong when measured, and a wrong ``replaces`` hides a true
record. A link points to a record that existed before it, so a chain ends.
A replacement counts while it can be seen: once the operator marks it stale, or
it is quarantined, the record it replaced holds again.

The operator can draw a link too, in the Atlas, between two records that stand
already. Those live in the Atlas's own events, as its marks do
(``curation.Marks.drawn``), and can be taken back.
"""

from __future__ import annotations

from dataclasses import dataclass
import json
import re
import sqlite3
from typing import TYPE_CHECKING, Any, Callable, Iterable, Mapping

if TYPE_CHECKING:
    from .curation import Marks

RELATIONS = ("because_of", "replaces")
MAX_LINKS = 10  # that one record names under one relation
AROUND_LIMIT = 6  # neighbours shown under one relation
TRACE_DEPTH = 5
TRACE_NODES = 20
PATH_NODES = 24  # records on the way of a decision, the decision among them
LINE_CHARS = 200
MIN_PREFIX = 8  # characters of an id that people and agents quote

# The relation as it reads from the other end.
REVERSED = {"because_of": "led_to", "replaces": "replaced_by", "mentions": "mentioned_by"}
_ID = r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}"
_NAMED = re.compile(rf"(?<![0-9A-Za-z/_.-])({_ID}|[0-9a-f]{{{MIN_PREFIX}}})(?![0-9A-Za-z_-])")
_PREFIX = re.compile(rf"[0-9a-f][0-9a-f-]{{{MIN_PREFIX - 1},}}")
_VISIBLE = "e.visibility != 'raw_only'"


@dataclass(frozen=True)
class Edge:
    """One step from a record: the relation as seen from it, the record it leads to, and the fact slot it is about."""

    relation: str
    target: str
    slot: str | None = None


@dataclass(frozen=True)
class Replacement:
    """The visible event that put another one out of date."""

    by: str
    since: str


def _find(connection: sqlite3.Connection, sql: str, identifier: str) -> list[sqlite3.Row]:
    """Rows of *sql* (which ends in a condition on ``{id}``) for an id, or for its unique beginning."""
    rows = connection.execute(sql.format(id="= ?"), (identifier,)).fetchall()
    if rows or not _PREFIX.fullmatch(identifier):
        return rows
    return connection.execute(sql.format(id="GLOB ? LIMIT 2"), (identifier + "*",)).fetchall()


def _event_id(connection: sqlite3.Connection, identifier: str) -> list[str]:
    return [row[0] for row in _find(connection, f"SELECT e.id FROM events e WHERE {_VISIBLE} AND e.id {{id}}", identifier)]


def _fact_id(connection: sqlite3.Connection, identifier: str) -> list[str]:
    return [row[0] for row in _find(
        connection, f"SELECT f.id FROM facts f JOIN events e ON e.id = f.event_id WHERE {_VISIBLE} AND f.id {{id}}",
        identifier)]


def resolve(connection: sqlite3.Connection, value: str) -> str:
    """The record *value* names, as ``event:<id>``, ``fact:<id>`` or ``note:<id>``; a ValueError when it names none.

    A bare id is an event, or else a fact, as in ``get_memory``. The first eight
    characters are enough when no other record begins with them.
    """
    kind, separator, identifier = value.strip().partition(":")
    kind, identifier = (kind.strip().lower(), identifier.strip()) if separator else ("", kind.strip())
    found: list[str] = []
    if identifier and kind in ("event", ""):
        found = [f"event:{one}" for one in _event_id(connection, identifier)]
    if identifier and kind in ("fact", "") and not found:
        found = [f"fact:{one}" for one in _fact_id(connection, identifier)]
    if identifier and kind == "note":
        found = [f"note:{row[0]}" for row in connection.execute(
            "SELECT id FROM documents WHERE id = ? AND deleted_at_utc IS NULL", (identifier,))]
    if len(found) > 1:
        raise ValueError(f"{value!r} begins more than one id: give the whole id")
    if not found:
        raise ValueError(f"{value!r} names no record: take the id from query_memory or get_memory, "
                         "or leave the link out")
    return found[0]


def resolve_entry(connection: sqlite3.Connection, entry: dict[str, Any]) -> None:
    """Put whole ids in place of what the author of *entry* named, each once; without links the keys go away.

    A record without links then has the same request hash as before 0.35.
    """
    named: dict[str, list[str]] = {}
    for relation in RELATIONS:
        values = entry.pop(relation, None)
        named[relation] = list(dict.fromkeys(resolve(connection, value) for value in values or []))
    for target in named["replaces"]:
        if not target.startswith("event:"):
            raise ValueError(f"replaces names events, not {target}: a fact is replaced with fact.supersedes, "
                             "and a note is its owner's file")
    named["because_of"] = [target for target in named["because_of"] if target not in named["replaces"]]
    entry.update({relation: targets for relation, targets in named.items() if targets})


def held_fact(connection: sqlite3.Connection, target: str) -> sqlite3.Row | None:
    """The current fact the event *target* holds: such an event is not put out of date beside its fact."""
    return connection.execute("SELECT id, slot_key FROM current_facts WHERE event_id = ? LIMIT 1",
                              (target.partition(":")[2],)).fetchone()


def record(connection: sqlite3.Connection, entry: dict[str, Any], event_id: str, observation_id: str, now: str) -> None:
    """Store the links of *entry*, inside its write transaction and after its fact.

    An event that holds a current fact cannot be put out of date beside its
    fact: the memory would call the same thing current and replaced.
    """
    for relation in RELATIONS:
        for target in entry.get(relation) or []:
            if target == f"event:{event_id}":
                raise ValueError(f"{relation} names the record itself")
            if relation == "replaces":
                held = held_fact(connection, target)
                if held is not None:
                    raise ValueError(
                        f"{target} holds the current fact {held['slot_key']}: replace that value in the same write "
                        f"with fact.supersedes={held['id']}, or name the event in because_of")
            connection.execute(
                "INSERT OR IGNORE INTO event_links(from_event_id, relation, to_target, observation_id, recorded_at_utc) "
                "VALUES (?,?,?,?,?)", (event_id, relation, target, observation_id, now))


def replacements(connection: sqlite3.Connection, *, stale: Iterable[str] = (),
                 drawn: Mapping[tuple[str, str, str], Any] | None = None) -> dict[str, Replacement]:
    """The events that no longer hold, by target, each with the newest record in its place.

    A replaced replacement leads on to the record that holds. *stale* are the
    targets the operator marked out of date: what they replaced holds again.
    *drawn* are the links the operator drew, by (from, relation, to), each with
    the place of its event in the order of writing (``seq``).
    """
    ignored = set(stale)
    direct: dict[str, Replacement] = {}
    try:
        rows = connection.execute(
            f"""SELECT e.rowid AS seq, l.to_target, l.from_event_id, e.recorded_at_utc FROM event_links l
            JOIN events e ON e.id = l.from_event_id
            WHERE l.relation = 'replaces' AND {_VISIBLE}""").fetchall()
    except sqlite3.OperationalError as exc:
        if "no such table" not in str(exc):
            raise
        return {}  # a reader of the new version beside a server that has not migrated yet
    named = [tuple(row) for row in rows]
    for (source, relation, target), mark in (drawn or {}).items():
        if relation == "replaces" and _event(connection, source.partition(":")[2]) is not None:
            named.append((mark.seq, target, source.partition(":")[2], mark.since))
    for _seq, target, by, since in sorted(named):
        if f"event:{by}" not in ignored:
            direct[target] = Replacement(by, since)
    held: dict[str, Replacement] = {}
    for target, step in direct.items():
        seen = {target}
        while (following := direct.get(f"event:{step.by}")) is not None and f"event:{step.by}" not in seen:
            seen.add(f"event:{step.by}")
            step = following
        held[target] = step
    return held


def _words(row: sqlite3.Row) -> str:
    """Everything an event's author wrote in it, for the ids it names."""
    try:
        checkpoint = (json.loads(row["payload_json"]) or {}).get("checkpoint") or {}
    except ValueError:
        checkpoint = {}
    said = [item for value in checkpoint.values() for item in (value if isinstance(value, list) else [value])]
    return "\n".join(str(part) for part in (row["text"], row["why"], *said) if part)


def _event(connection: sqlite3.Connection, event_id: str) -> sqlite3.Row | None:
    return connection.execute(
        f"""SELECT e.rowid AS seq, e.id, e.recorded_at_utc, e.actor, e.project, e.category, e.text, e.why, e.payload_json
        FROM events e WHERE e.id = ? AND {_VISIBLE}""", (event_id,)).fetchone()


def _event_of(connection: sqlite3.Connection, target: str) -> tuple[str, str | None] | None:
    """The node a stored target stands for: a fact is the event that set it, with its slot."""
    kind, _, identifier = target.partition(":")
    if kind != "fact":
        return target, None
    row = connection.execute("SELECT event_id, slot_key FROM facts WHERE id = ?", (identifier,)).fetchone()
    return (f"event:{row['event_id']}", row["slot_key"]) if row and row["event_id"] else None


def _mentioned(connection: sqlite3.Connection, row: sqlite3.Row) -> list[Edge]:
    """The records whose ids an event's own words name."""
    edges = []
    for named in dict.fromkeys(match.group(1) for match in _NAMED.finditer(_words(row))):
        try:
            node = _event_of(connection, resolve(connection, named))
        except ValueError:  # a commit, a checksum
            continue
        if node is not None and node[0] != f"event:{row['id']}":
            edges.append(Edge("mentions", *node))
    return edges


def _mentioning(connection: sqlite3.Connection, event_id: str) -> list[Edge]:
    """The events whose own words name *event_id* or a fact it set; the Atlas's marks are not among them."""
    edges = []
    wanted = [event_id, *(row[0] for row in connection.execute("SELECT id FROM facts WHERE event_id = ?", (event_id,)))]
    for identifier in wanted:
        if not re.fullmatch(_ID, identifier):
            continue
        for row in connection.execute(
            f"""SELECT e.id, e.text, e.why, e.payload_json FROM events_fts JOIN events e ON e.rowid = events_fts.rowid
            WHERE events_fts MATCH ? AND {_VISIBLE} AND COALESCE(e.category, '') != 'curation' AND e.id != ?
            ORDER BY e.rowid""", (f'"{identifier[:MIN_PREFIX]}"', event_id)):
            names = {match.group(1) for match in _NAMED.finditer(_words(row))}
            if identifier in names or identifier[:MIN_PREFIX] in names:
                edges.append(Edge("mentioned_by", f"event:{row['id']}"))
    return edges


def outward(connection: sqlite3.Connection, target: str, marks: Marks) -> list[Edge]:
    """What the record *target* rests on, replaces and mentions: the way to its reasons."""
    kind, _, event_id = target.partition(":")
    if kind != "event":
        return []  # a note's own links are its file's
    row = _event(connection, event_id)
    if row is None:
        return []
    edges = []
    for relation, to_target in connection.execute(
            "SELECT relation, to_target FROM event_links WHERE from_event_id = ? ORDER BY relation, to_target", (event_id,)):
        if (node := _event_of(connection, to_target)) is not None:
            edges.append(Edge(relation, *node))
    edges += [Edge(relation, to_target) for source, relation, to_target in marks.drawn if source == target]
    edges += [Edge("replaces", f"event:{old}", slot) for old, slot in connection.execute(
        """SELECT o.event_id, o.slot_key FROM facts n JOIN fact_supersessions s ON s.new_fact_id = n.id
        JOIN facts o ON o.id = s.old_fact_id WHERE n.event_id = ? AND o.event_id IS NOT NULL AND o.event_id != n.event_id
        ORDER BY o.recorded_at_utc DESC, o.id""", (event_id,))]
    return _once(edges + _mentioned(connection, row))


def inward(connection: sqlite3.Connection, target: str, marks: Marks) -> list[Edge]:
    """What rests on the record *target*, replaced it or mentions it: the way to what came of it."""
    kind, _, identifier = target.partition(":")
    targets = [target]
    if kind == "event":
        targets += [f"fact:{row[0]}" for row in connection.execute("SELECT id FROM facts WHERE event_id = ?", (identifier,))]
    edges = [Edge(REVERSED[row["relation"]], f"event:{row['from_event_id']}") for row in connection.execute(
        f"""SELECT l.relation, l.from_event_id FROM event_links l JOIN events e ON e.id = l.from_event_id
        WHERE l.to_target IN ({', '.join('?' for _ in targets)}) AND {_VISIBLE} ORDER BY e.rowid""", targets)]
    edges += [Edge(REVERSED[relation], source) for source, relation, to_target in marks.drawn if to_target == target]
    if kind == "event":
        edges += [Edge("replaced_by", f"event:{new}", slot) for new, slot in connection.execute(
            """SELECT n.event_id, o.slot_key FROM facts o JOIN fact_supersessions s ON s.old_fact_id = o.id
            JOIN facts n ON n.id = s.new_fact_id WHERE o.event_id = ? AND n.event_id IS NOT NULL AND n.event_id != o.event_id
            ORDER BY n.recorded_at_utc, n.id""", (identifier,))]
        edges += _mentioning(connection, identifier)
    return _once(edges)


def _once(edges: Iterable[Edge]) -> list[Edge]:
    """Each neighbour once, under the first relation that led to it: a named link says more than a mention."""
    seen: dict[str, Edge] = {}
    for edge in edges:
        seen.setdefault(edge.target, edge)
    return list(seen.values())


def _line(connection: sqlite3.Connection, edge: Edge, replaced: dict[str, Replacement]) -> dict[str, Any] | None:
    """The neighbour at the end of *edge* on one line; None when it may not be shown."""
    kind, _, identifier = edge.target.partition(":")
    if kind == "note":
        row = connection.execute("SELECT title, project, modified_at_utc FROM documents "
                                 "WHERE id = ? AND deleted_at_utc IS NULL", (identifier,)).fetchone()
        return None if row is None else {"id": edge.target, "when": (row["modified_at_utc"] or "")[:10], "text": row["title"]}
    row = _event(connection, identifier)
    if row is None:
        return None
    flat = " ".join((row["text"] or "").split())
    line = {"id": edge.target, "when": (row["recorded_at_utc"] or "")[:10], "agent": row["actor"],
            "text": flat if len(flat) <= LINE_CHARS else flat[: LINE_CHARS - 1].rstrip() + "…"}
    if edge.slot:
        line["fact"] = edge.slot
    if (later := replaced.get(edge.target)) is not None and edge.relation != "replaces":
        line["replaced_by"] = f"event:{later.by}"
    return line


def around(connection: sqlite3.Connection, target: str, marks: Marks) -> dict[str, Any]:
    """The direct links of the record *target*, by relation; a relation without any is left out.

    ``more`` counts the neighbours beyond AROUND_LIMIT of each relation.
    """
    view: dict[str, Any] = {}
    more: dict[str, int] = {}
    for edge in outward(connection, target, marks) + inward(connection, target, marks):
        line = _line(connection, edge, marks.replaced)
        if line is None:
            continue
        if len(view.setdefault(edge.relation, [])) < AROUND_LIMIT:
            view[edge.relation].append(line)
        else:
            more[edge.relation] = more.get(edge.relation, 0) + 1
    return view | ({"more": more} if more else {})


def trace(connection: sqlite3.Connection, target: str, direction: str, marks: Marks) -> dict[str, Any]:
    """The chain from the record *target*: ``why`` to its reasons, ``effect`` to what came of it.

    A line per record in reading order, ``depth`` steps away; each record once,
    TRACE_DEPTH steps and TRACE_NODES records at most (``cut`` says it stopped there).
    """
    step = {"why": outward, "effect": inward}[direction]
    chain: list[dict[str, Any]] = []
    seen = {target}
    cut = False

    def follow(node: str, depth: int) -> None:
        nonlocal cut
        for edge in step(connection, node, marks):
            if edge.target in seen:
                continue
            if depth > TRACE_DEPTH or len(chain) >= TRACE_NODES:
                cut = True
                return
            line = _line(connection, edge, marks.replaced)
            if line is None:
                continue
            seen.add(edge.target)
            chain.append({"depth": depth, "relation": edge.relation} | line)
            follow(edge.target, depth + 1)

    follow(target, 1)
    return {"chain": chain} | ({"cut": True} if cut else {})


def path(connection: sqlite3.Connection, target: str, marks: Marks) -> dict[str, Any] | None:
    """The way the record *target* came to be and what came of it, oldest first; None when it is linked to nothing.

    Each step says how it is tied to earlier steps (``ties``), in its own words
    first: what it replaces, what it rests on, what it mentions. ``cut`` says
    that the way goes on past PATH_NODES records or TRACE_DEPTH steps.
    """
    found = {target}
    out: dict[str, list[Edge]] = {}
    cut = False

    def leaving(node: str) -> list[Edge]:
        if node not in out:
            out[node] = outward(connection, node, marks)
        return out[node]

    walks: tuple[Callable[[str], list[Edge]], ...] = (leaving, lambda node: inward(connection, node, marks))
    for walk in walks:
        seen, ring = {target}, [target]
        for depth in range(TRACE_DEPTH + 1):
            following = [edge for node in ring for edge in walk(node) if edge.target not in seen]
            ring = []
            for edge in following:
                if edge.target in seen or _line(connection, edge, marks.replaced) is None:
                    continue
                if depth == TRACE_DEPTH or len(found) >= PATH_NODES:
                    cut = True
                    break
                seen.add(edge.target)
                found.add(edge.target)
                ring.append(edge.target)
    if len(found) == 1:
        return None
    steps, order = [], {}
    for node in found:
        kind, _, identifier = node.partition(":")
        if kind == "note":
            row = connection.execute("SELECT title, modified_at_utc FROM documents WHERE id = ?", (identifier,)).fetchone()
            step = {"id": node, "when": row["modified_at_utc"], "kind": "note", "text": row["title"]}
        else:
            row = _event(connection, identifier)
            order[node] = row["seq"]  # two records of one second stand as they were written
            step = {"id": node, "when": row["recorded_at_utc"], "kind": row["category"], "agent": row["actor"], "text": row["text"]}
        step["ties"] = [{"relation": edge.relation, "to": edge.target} | ({"fact": edge.slot} if edge.slot else {})
                        for edge in leaving(node) if edge.target in found]
        steps.append(step | {key: value for key, value in marks.labels(node).items() if key != "pinned"})
    steps.sort(key=lambda step: (step["when"] or "", order.get(step["id"], 0)))
    return {"steps": steps} | ({"cut": True} if cut else {})
