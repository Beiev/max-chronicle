"""Explicit agent observations, task handoffs, and revisioned facts.

This module never infers facts from prose. Callers supply structured assertions;
the transaction preserves their evidence and rejects stale replacements.
"""

from __future__ import annotations

import base64
import hashlib
import json
import sqlite3
import uuid
from datetime import datetime, timedelta, timezone
from typing import Annotated, Any, Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator

from . import asks, curation, links
from .identity import UNKNOWN_AGENT, Registry, Scope, fold, fold_sql
from .store import config_from_manifest, guard_visibility, open_connection

Item = Annotated[str, Field(min_length=1, max_length=1000)]


class Checkpoint(BaseModel):
    """Working state another agent can resume without the previous conversation."""

    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    goal: str = Field(
        min_length=1, max_length=2000, description="What this task should accomplish."
    )
    completed: list[Item] = Field(
        default_factory=list, max_length=20, description="Work already completed."
    )
    verification: list[Item] = Field(
        default_factory=list,
        max_length=20,
        description="Checks actually run and their outcomes.",
    )
    open_questions: list[Item] = Field(
        default_factory=list,
        max_length=20,
        description="Unresolved questions, blockers, or uncertainty.",
    )
    next_steps: list[Item] = Field(
        default_factory=list,
        max_length=20,
        description="Concrete steps for the next agent.",
    )
    status: Literal["active", "blocked", "completed", "cancelled"] | None = Field(
        default=None,
        description="Where the task stands: active, blocked (waits for someone), completed (the goal is met) or "
                    "cancelled. A completed or cancelled task leaves every brief until a later checkpoint reopens it.",
    )


class FactInput(BaseModel):
    """An explicit scoped assertion; supersedes is an optimistic revision check.

    With ``retire`` it takes the current value out of the slot and puts nothing
    in its place: the rule no longer holds, or another slot says it.
    """

    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    slot: str = Field(
        min_length=1,
        max_length=200,
        description="Stable knowledge key, e.g. project.status or deployment.target.",
    )
    value: str | None = Field(
        default=None,
        min_length=1,
        max_length=4000,
        description="Asserted value of this knowledge key; leave it out only with retire.",
    )
    kind: Literal["observed", "decision", "assumption"] | None = Field(
        default=None,
        description="Whether this is observed, chosen, or still an assumption; required with a value.",
    )
    supersedes: str | None = Field(
        default=None,
        max_length=128,
        description="Current fact ID being replaced; required when changing an existing value.",
    )
    retire: bool = Field(
        default=False,
        description="Take the current value out of the slot without a new one: it no longer holds. Needs supersedes, "
                    "no value; say in the event's text why. The event that set it stays in the history.",
    )

    @model_validator(mode="after")
    def _complete(self) -> "FactInput":
        if self.retire:
            if self.value is not None or not self.supersedes:
                raise ValueError("retire takes supersedes=<current fact ID> and no value")
        elif self.value is None or self.kind is None:
            raise ValueError('a fact needs a value and a kind, e.g. {"slot": "deploy.target", "value": "staging", '
                             '"kind": "decision"}')
        return self


def _json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def _hash(value: Any) -> str:
    return hashlib.sha256(_json(value).encode()).hexdigest()


def validate_entry(entry: dict[str, Any]) -> None:
    for key in ("project", "task_id", "session_id", "request_id"):
        value = entry.get(key)
        if value is not None:
            if not isinstance(value, str) or not value.strip() or len(value) > 200:
                raise ValueError(
                    f"{key} must be a non-empty string of at most 200 characters"
                )
            entry[key] = value.strip()
    if entry.get("task_id") and not entry.get("project"):
        raise ValueError("task_id requires project")
    if entry.get("checkpoint") is not None:
        if not entry.get("project") or not entry.get("task_id"):
            raise ValueError("checkpoint requires project and task_id")
        checkpoint = Checkpoint.model_validate(entry["checkpoint"]).model_dump()
        if checkpoint["status"] is None:  # not said: absent, as before 0.34, so an old request keeps its hash
            del checkpoint["status"]
        entry["checkpoint"] = checkpoint
    if entry.get("fact") is not None:
        fact = FactInput.model_validate(entry["fact"]).model_dump()
        if not fact["retire"]:  # absent, as before 0.34, so an old request keeps its hash
            del fact["retire"]
        entry["fact"] = fact
    if entry.get("ask") is None:
        entry.pop("ask", None)
    else:
        entry["ask"] = asks.validate(entry["ask"])
    for relation in links.RELATIONS:
        named = entry.get(relation)
        if named is None:
            continue
        if not isinstance(named, list) or not all(isinstance(item, str) and 0 < len(item.strip()) <= 200 for item in named):
            raise ValueError(f"{relation} is a list of record ids, each event:<id>, fact:<id> or note:<id>")
        if len(named) > links.MAX_LINKS:
            raise ValueError(f"{relation} names at most {links.MAX_LINKS} records")


_REQUEST_KEYS = (
    "domain",
    "project",
    "task_id",
    "text",
    "why",
    "category",
    "id",
    "recorded_at",
    "source_files",
    "checkpoint",
    "fact",
)


def _request_input(entry: dict[str, Any]) -> dict[str, Any]:
    """What the caller sent: names as given, before the registry made them canonical."""
    material = {key: entry.get(key) for key in _REQUEST_KEYS}
    for key in ("project", "domain"):
        if entry.get(f"{key}_raw") is not None:
            material[key] = entry[f"{key}_raw"]
    # Only when given: a request from before 0.35 (links) or 0.37 (ask) keeps its hash.
    return material | {key: entry[key] for key in (*links.RELATIONS, "ask") if entry.get(key)}


# Part of every request hash since 0.13.0, so hashes 0.12.0 stored and hashes
# stored now never coincide: the compatibility rules for 0.12.0's requests can
# only ever match a request 0.12.0 wrote.
REQUEST_HASH_FORMAT = 2


def request_hash(entry: dict[str, Any]) -> str:
    # A retry resends the same input. A transport reconnect may assign a new
    # session ID to it; the original observation keeps its originating session.
    # Names count as given, so a registry change between a write and its retry
    # changes nothing. An agent taken from the session or the MCP client rather
    # than named by the caller can change on a reconnect, so only a named agent
    # is part of the input (W6).
    material = _request_input(entry) | {"hash_format": REQUEST_HASH_FORMAT}
    if entry.get("agent_source", "explicit") == "explicit":
        material["agent"] = entry.get("actor_raw", entry.get("agent"))
    return _hash(material)


# 0.12.0's rules, in its order: "opencode-glm5.2" was glm, not opencode.
_AGENT_RULES_0_12 = (("prefix", "claude"), ("part", "glm"), ("part", "deepseek"), ("prefix", "codex"),
                     ("prefix", "gemini"), ("prefix", "opencode"), ("prefix", "transcript-analyst"))


def _agent_0_12(name: str | None) -> str:
    """The agent 0.12.0's MCP server hashed for *name*: lower case, then its fixed rules."""
    agent = (name or UNKNOWN_AGENT).strip().lower()
    if agent == "operator":
        return "claude"
    for kind, value in _AGENT_RULES_0_12:
        if (agent.startswith(value) if kind == "prefix" else value in agent):
            return value
    return agent


def _earlier_request_hashes(entry: dict[str, Any]) -> set[str]:
    """The hashes 0.12.0 stored for the same input, which carry no hash format.

    Its MCP server hashed the agent it normalised, and "mcp" when the caller
    named none; its CLI and Python API hashed the agent as given, or none. A
    caller who names an agent now matches only what 0.12.0 made of that name,
    so a retry cannot change the author of an earlier request.
    """
    material = _request_input(entry)
    given = entry.get("actor_raw", entry.get("agent"))
    agents = {given, _agent_0_12(given)}
    if entry.get("agent_source", "explicit") not in ("explicit", "session"):
        agents |= {None, UNKNOWN_AGENT}
    hashes = {_hash(material | {"agent": agent}) for agent in agents}
    if entry.get("agent_source", "explicit") != "explicit":
        # Pre-release builds of 0.13.0 left an implicit agent out and had no
        # hash format; 0.12.0 always hashed an agent key, so this matches
        # neither its requests nor any written now.
        hashes.add(_hash(material))
    return hashes


def request_receipt(
    connection: sqlite3.Connection, entry: dict[str, Any]
) -> dict | None:
    if not entry.get("request_id"):
        return None
    row = connection.execute(
        "SELECT * FROM event_observations WHERE request_id = ?", (entry["request_id"],)
    ).fetchone()
    if row is None:
        return None
    if row["request_hash"] != request_hash(entry) and row["request_hash"] not in _earlier_request_hashes(entry):
        raise ValueError(
            "request_id already exists with different input; use a new request_id"
        )
    return _observation(row)


def _observation(row) -> dict[str, Any]:
    payload = json.loads(row["payload_json"])
    return {
        "observation_id": row["id"],
        "event_id": row["event_id"],
        "agent": row["actor"],
        "session_id": row["session_id"],
        "project": row["project"],
        "task_id": row["task_id"],
        "domain": row["domain"],
        "recorded_at_utc": row["recorded_at_utc"],
        "text": payload.get("text", ""),
        "why": payload.get("why"),
        "evidence": payload.get("evidence", []),
        "checkpoint": payload.get("checkpoint"),
        "fact_id": payload.get("fact_id"),
    }


def record_observation(
    connection: sqlite3.Connection,
    entry: dict[str, Any],
    event_id: str,
    evidence: list[dict],
    identities: Registry | None = None,
) -> dict:
    fingerprint = request_hash(entry)
    # The author is part of an observation even when it is not part of the
    # request: two agents confirming the same text are two observations.
    observation_hash = _hash(
        [fingerprint, entry.get("agent"), entry.get("session_id"), evidence, entry.get("request_id")]
    )
    previous = connection.execute(
        "SELECT * FROM event_observations WHERE event_id = ? AND observation_hash = ?",
        (event_id, observation_hash),
    ).fetchone()
    if previous is not None:
        return _observation(previous)
    observation_id = str(uuid.uuid4())
    now = (
        datetime.now(timezone.utc)
        .isoformat(timespec="milliseconds")
        .replace("+00:00", "Z")
    )
    payload = {**entry, "evidence": evidence}
    if entry.get("fact"):
        payload["fact_id"] = _record_fact(
            connection, entry, observation_id, event_id, evidence, now,
            identities or Registry.from_manifest(None),
        )
    connection.execute(
        """INSERT INTO event_observations(id,event_id,request_id,request_hash,observation_hash,
        domain,project,task_id,session_id,actor,recorded_at_utc,payload_json,visibility)
        VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)""",
        (
            observation_id,
            event_id,
            entry.get("request_id"),
            fingerprint,
            observation_hash,
            entry["domain"],
            entry.get("project"),
            entry.get("task_id"),
            entry.get("session_id"),
            entry.get("agent"),
            now,
            _json(payload),
            guard_visibility(entry.get("memory_guard")),
        ),
    )
    links.record(connection, entry, event_id, observation_id, now)
    return _observation(
        connection.execute(
            "SELECT * FROM event_observations WHERE id = ?", (observation_id,)
        ).fetchone()
    )


def _active_facts(connection, entry: dict[str, Any], slot: str, identities: Registry) -> list:
    """The active facts for *slot* in the entry's scope under any spelling of its names, newest first (FR-14).

    More than one is a conflict that predates the registry: the spellings were
    separate slots when those facts were recorded.
    """
    scope = identities.scope(domain=entry["domain"], project=entry.get("project"), task_id=entry.get("task_id"))
    project, task = "project", "task_id"
    where, params = scope.where(domain="domain", project=project, task=task)
    # A fact without a project or task belongs to that wider scope only.
    if scope.project is None:
        where += f" AND {project} IS NULL"
    if scope.task_id is None:
        where += f" AND {task} IS NULL"
    return connection.execute(
        "SELECT * FROM facts WHERE " + where
        + " AND slot_key=? AND status='active' AND expired_at_utc IS NULL ORDER BY recorded_at_utc DESC, id DESC",
        (*params, slot),
    ).fetchall()


def _not_current(connection, expected: str, current) -> str:
    """Why *expected* cannot be superseded here: it lives in another scope, or something took its place."""
    named = connection.execute("SELECT * FROM facts WHERE id = ?", (expected,)).fetchone()
    if named is not None and named["status"] == "active" and named["expired_at_utc"] is None:
        own = {"domain": named["domain"], "project": named["project"], "task_id": named["task_id"]}
        scope = ", ".join(f"{name} {value or 'none'}" for name, value in own.items())
        return (f"supersedes names a current fact of another scope: {named['slot_key']} belongs to {scope}. "
                "Write with the same slot, domain, project and task_id")
    if current is not None:
        return f"supersedes is not the current fact: that is {current['id']} now, read it before replacing it"
    return "supersedes is not the current fact; reload task context before replacing it"


def _record_fact(connection, entry, episode_id, event_id, evidence, now, identities: Registry) -> str:
    fact = entry["fact"]
    group = _json([entry.get("project"), entry.get("task_id")])
    actives = _active_facts(connection, entry, fact["slot"], identities)
    current = actives[0] if actives else None
    retire = bool(fact.get("retire"))
    unchanged = (
        current is not None
        and current["value_key"] == fact["value"]
        and current["kind"] == fact["kind"]
        # The record that set it goes out of date with this write: the value moves to this one.
        and f"event:{current['event_id']}" not in (entry.get("replaces") or [])
    )
    expected = fact.get("supersedes")
    if expected and (current is None or current["id"] != expected):
        raise ValueError(_not_current(connection, expected, current))
    if current is not None and not unchanged and expected != current["id"]:
        raise ValueError(
            f"Changing this slot requires supersedes=current fact {current['id']}"
        )
    attributes = {
        "project": entry.get("project"),
        "task_id": entry.get("task_id"),
        "kind": fact["kind"],
        "event_id": event_id,
        "observation_id": episode_id,
    }
    connection.execute(
        """INSERT INTO episodes(id,domain,group_id,source,content,content_hash,created_at_utc,valid_at_utc,metadata_json)
        VALUES (?,?,?,?,?,?,?,?,?)""",
        (
            episode_id,
            entry["domain"],
            group,
            entry.get("agent") or "unknown",
            entry["text"],
            _hash(entry["text"]),
            now,
            now,
            _json({**attributes, "evidence": evidence}),
        ),
    )
    tx = connection.execute(
        """INSERT INTO fact_transactions(domain,operation,actor,episode_id,recorded_at_utc,reason)
        VALUES (?,?,?,?,?,?)""",
        (entry["domain"], "retire" if retire else "record_episode", entry.get("agent"), episode_id, now, entry.get("why")),
    ).lastrowid
    fact_id = current["id"] if unchanged or retire else str(uuid.uuid4())
    replaced = current is not None and not unchanged
    # Replacing the newest value settles the slot: values that other spellings
    # of its names held, as separate slots before the registry, retire with it.
    merged = list(actives[1:]) if expected else []
    # Old values leave the slot before the new one enters it, so the slot never
    # holds two active values (0015).
    for old in ([current] if replaced else []) + merged:
        connection.execute(
            "UPDATE facts SET status='retired', expired_at_utc=?, valid_to_utc=?, expired_tx_id=? WHERE id=?",
            (now, now, tx, old["id"]),
        )
    if retire:
        for old in actives:
            connection.execute(
                """INSERT INTO fact_mutation_log(domain,action,fact_id,previous_fact_id,tx_id,reason,recorded_at_utc)
                VALUES (?,'retire',?,NULL,?,?,?)""",
                (entry["domain"], old["id"], tx, entry["text"], now),
            )
    elif not unchanged:
        connection.execute(
            """INSERT INTO facts(id,domain,project,task_id,kind,event_id,observation_id,fact_text,fact_hash,
            recorded_at_utc,valid_from_utc,valid_from_precision,created_tx_id,slot_key,value_key,cardinality,
            attributes_json,attributed_to)
            VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
            (
                fact_id,
                entry["domain"],
                entry.get("project"),
                entry.get("task_id"),
                fact["kind"],
                event_id,
                episode_id,
                f"{fact['slot']}: {fact['value']}\n{entry['text']}",
                _hash(fact),
                now,
                now,
                "instant",
                tx,
                fact["slot"],
                fact["value"],
                "single",
                _json(attributes),
                entry.get("agent"),
            ),
        )
        if replaced:
            connection.execute(
                "INSERT INTO fact_supersessions(old_fact_id,new_fact_id,reason,tx_id) VALUES (?,?,'manual',?)",
                (current["id"], fact_id, tx),
            )
        connection.execute(
            """INSERT INTO fact_mutation_log(domain,action,fact_id,previous_fact_id,tx_id,reason,recorded_at_utc)
            VALUES (?,'create',?,?,?,?,?)""",
            (
                entry["domain"],
                fact_id,
                current["id"] if current else None,
                tx,
                entry.get("why"),
                now,
            ),
        )
    for other in [] if retire else merged:
        connection.execute(
            "INSERT INTO fact_supersessions(old_fact_id,new_fact_id,reason,tx_id) VALUES (?,?,'merge',?)",
            (other["id"], fact_id, tx),
        )
        connection.execute(
            """INSERT INTO fact_mutation_log(domain,action,fact_id,previous_fact_id,tx_id,reason,recorded_at_utc)
            VALUES (?,'retire',?,NULL,?,?,?)""",
            (entry["domain"], other["id"], tx, f"merged into {fact_id}", now),
        )
    connection.execute(
        "INSERT INTO fact_observations(fact_id,episode_id,reference_time_utc,episode_valid_at_utc,extractor_version) VALUES (?,?,?,?,?)",
        (fact_id, episode_id, now, now, "explicit-v1"),
    )
    return fact_id


# The columns that place a fact: its scope, kind and the event it came from.
FACT_SCOPE = ("event_id", "kind", "observation_id", "project", "task_id")
OPEN_TASK_LIMIT = 5
OPEN_TASK_NEXT_STEPS = 3  # enough to choose a task; its own scope returns the full checkpoint
CLOSED_TASK_STATUSES = ("completed", "cancelled")
OPEN_TASK_STATES = ("active", "blocked")
# A task nobody touched for this long is asleep, not open: it leaves the brief,
# keeps its checkpoint, and wakes with the next record. Silence never closes it.
DORMANT_AFTER_DAYS = 14
# Upkeep of the memory itself (a fact corrected, a record tidied) is not work on the task; nor is a question to
# the operator, whose answer is.
UPKEEP_CATEGORY = "maintenance"
# What agents wrote in task.status facts before the checkpoint had a status.
_STATUS_WORDS = {"done": "completed", "closed": "completed", "finished": "completed", "canceled": "cancelled",
                 "dropped": "cancelled", "waiting": "blocked", "paused": "blocked"}
_CURSOR_ERROR = "Invalid cursor or cursor belongs to another scope"


def _encode_cursor(scope: Scope, seq: int) -> str:
    return base64.urlsafe_b64encode(_json({"v": 1, "scope": scope.key, "seq": seq}).encode()).decode()


def _decode_cursor(value: str, scope: Scope, identities: Registry) -> int:
    """The position a cursor issued for *scope* holds, whichever spellings it was issued for.

    A cursor issued before the registry holds the names as they were given,
    and stays valid for every spelling of the same scope (FR-14).
    """
    try:
        cursor = json.loads(base64.urlsafe_b64decode(value.encode()))
        domain, project, task_id = cursor["scope"]
        issued = identities.scope(domain=domain, project=project, task_id=task_id)
        if issued.key != scope.key or cursor["v"] != 1 or type(cursor["seq"]) is not int or cursor["seq"] < 0:
            raise ValueError()
    except Exception as exc:
        raise ValueError(_CURSOR_ERROR) from exc
    return cursor["seq"]


def _scope_filter(scope: Scope) -> tuple[str, tuple]:
    """Observations in scope under any spelling of its names, without quarantined ones (FR-1, FR-14)."""
    where, params = scope.where(domain="o.domain", project="o.project", task="o.task_id")
    return where + " AND e.visibility != 'raw_only' AND o.visibility != 'raw_only'", params


def task_states(
    connection, identities: Registry, *, domain: str | None = None, project: str | None = None,
    now: datetime | None = None,
) -> list[dict]:
    """Every task in scope that has a checkpoint, latest activity first, with where it stands.

    ``state`` is active, blocked, dormant, completed or cancelled. The newest
    statement counts: a checkpoint's own ``status`` or a visible ``task.status``
    fact in any domain (a quarantined one does not). A later checkpoint that
    names next steps reopens a closed task. The operator's word from the page
    of what waits counts as one, and can put a task to rest: asleep until its
    next record. An open task without any record for DORMANT_AFTER_DAYS is
    dormant; a record of category maintenance does not count, nor a question to
    the operator. A task is one project and task id under any of their
    spellings (FR-14).
    """
    return _task_states(connection, identities, identities.scope(domain=domain, project=project), now)


def open_tasks(
    connection, identities: Registry, *, domain: str | None = None, project: str | None = None,
    limit: int = OPEN_TASK_LIMIT, now: datetime | None = None,
) -> list[dict]:
    """The tasks at work in scope, active or blocked, latest first (FR-12)."""
    states = task_states(connection, identities, domain=domain, project=project, now=now)
    return [task for task in states if task["state"] in OPEN_TASK_STATES][:limit]


def _task_states(connection, identities: Registry, scope: Scope, now: datetime | None) -> list[dict]:
    where, params = _scope_filter(scope)
    project_sql, project_params = identities.project_sql("o.project")
    latest = connection.execute(
        """SELECT * FROM (
            SELECT s.*, ROW_NUMBER() OVER (PARTITION BY s.task_project, s.task_key ORDER BY s.seq DESC) AS latest
            FROM (
                SELECT o.*, """ + project_sql + """ AS task_project, """ + fold_sql("o.task_id") + """ AS task_key
                FROM event_observations o JOIN events e ON e.id=o.event_id
                WHERE """ + where + """ AND o.task_id IS NOT NULL
                  AND json_type(o.payload_json,'$.checkpoint')='object'
            ) AS s
        ) WHERE latest = 1""", (*project_params, *params)).fetchall()
    if not latest:
        return []
    touched = {(row[0], row[1]): row[2] for row in connection.execute(
        "SELECT " + project_sql + " AS task_project, " + fold_sql("o.task_id") + " AS task_key, MAX(o.recorded_at_utc) "
        "FROM event_observations o JOIN events e ON e.id=o.event_id WHERE " + where + " AND o.task_id IS NOT NULL "
        "AND COALESCE(e.category, '') != ? AND json_type(o.payload_json,'$.ask') IS NULL GROUP BY task_project, task_key",
        (*project_params, *params, UPKEEP_CATEGORY))}
    said: dict[tuple, tuple[str, str]] = {}  # task -> (when, status), the newest statement
    for row in connection.execute(
        "SELECT " + project_sql + " AS task_project, " + fold_sql("o.task_id") + " AS task_key, o.recorded_at_utc, "
        "json_extract(o.payload_json,'$.checkpoint.status') FROM event_observations o JOIN events e ON e.id=o.event_id "
        "WHERE " + where + " AND json_extract(o.payload_json,'$.checkpoint.status') IS NOT NULL ORDER BY o.seq",
        (*project_params, *params),
    ):
        said[row[0], row[1]] = (row[2], row[3])
    fact_project_sql, fact_project_params = identities.project_sql("f.project")
    for row in connection.execute(
        "SELECT " + fact_project_sql + " AS task_project, " + fold_sql("f.task_id") + " AS task_key, f.recorded_at_utc, "
        "lower(trim(f.value_key)) FROM current_facts f JOIN events fe ON fe.id=f.event_id "
        "WHERE f.slot_key='task.status' AND fe.visibility != 'raw_only' ORDER BY f.recorded_at_utc, f.id",
        fact_project_params,
    ):
        key = (row[0], row[1])
        if key not in said or said[key][0] <= row[2]:
            said[key] = (row[2], _STATUS_WORDS.get(row[3], row[3]))
    # What the operator said on the page of what waits: a task closed, or put to rest until somebody works on it.
    resting: dict[tuple, str] = {}
    for (project, task_id), (when, status) in curation.task_words(connection).items():
        key = (identities.project(project), fold(task_id))
        if status == "dormant":
            resting[key] = when
        elif key not in said or said[key][0] <= when:
            said[key] = (when, status)
    asleep_since = ((now or datetime.now(timezone.utc)) - timedelta(days=DORMANT_AFTER_DAYS)).strftime("%Y-%m-%dT%H:%M:%SZ")
    tasks = []
    for row in latest:
        key = (row["task_project"], row["task_key"])
        observation = _observation(row)
        checkpoint = observation["checkpoint"]
        next_steps = checkpoint.get("next_steps") or []
        when, status = said.get(key, ("", "active"))
        last = max(touched.get(key, ""), observation["recorded_at_utc"])
        if status in CLOSED_TASK_STATUSES and not (observation["recorded_at_utc"] > when and next_steps):
            state = status
        elif last < asleep_since or last <= resting.get(key, ""):
            state = "dormant"
        else:
            state = "blocked" if status == "blocked" else "active"
        tasks.append({
            key: observation[key] for key in ("project", "task_id", "agent", "recorded_at_utc", "event_id")
        } | {"project": identities.project(observation["project"]), "goal": checkpoint.get("goal"),
             "next_steps": next_steps[:OPEN_TASK_NEXT_STEPS], "state": state, "last_activity_utc": last})
    tasks.sort(key=lambda task: task["last_activity_utc"], reverse=True)
    return tasks


def task_context(
    manifest: dict,
    *,
    domain: str | None,
    project: str | None,
    task_id: str | None,
    since: str | None = None,
    before: str | None = None,
    limit: int = 10,
) -> dict:
    """A resumable observation stream; new confirmations advance its cursor.

    ``since`` pages forward to newer changes, ``before`` back to older ones.
    Only a named task has a checkpoint to resume; without ``task_id`` the
    context lists the open tasks in scope instead (FR-12).
    """
    if not 1 <= limit <= 100:
        raise ValueError("limit must be between 1 and 100")
    if task_id and not project:
        raise ValueError("task_id requires project")
    if since and before:
        raise ValueError("since and before are exclusive: page one way at a time")
    config = config_from_manifest(manifest)
    identities = config.identities
    scope = identities.scope(domain=domain, project=project, task_id=task_id)
    after = _decode_cursor(since, scope, identities) if since else 0
    older_than = _decode_cursor(before, scope, identities) if before else None
    where, params = _scope_filter(scope)
    fact_where, fact_params = scope.where(
        domain="f.domain",
        project="f.project",
        task="f.task_id",
        task_or_unset=True,
    )
    with open_connection(config) as connection:
        rows = connection.execute(
            "SELECT o.* FROM event_observations o JOIN events e ON e.id=o.event_id WHERE "
            + where
            + " AND o.seq > ? AND (? IS NULL OR o.seq < ?) ORDER BY o.seq "
            + ("ASC" if since else "DESC")
            + " LIMIT ?",
            (*params, after, older_than, older_than, limit + 1),
        ).fetchall()
        more = bool(since and len(rows) > limit)
        has_older = bool(not since and len(rows) > limit)
        rows = rows[:limit]
        if not since:
            rows = list(reversed(rows))
        # From the page itself, so no change recorded meanwhile is skipped; after
        # an older page, following it forward rereads what is newer.
        next_seq = rows[-1]["seq"] if rows else after
        if since and rows:
            has_older = connection.execute(
                "SELECT EXISTS (SELECT 1 FROM event_observations o JOIN events e ON e.id=o.event_id WHERE "
                + where + " AND o.seq < ?)",
                (*params, rows[0]["seq"]),
            ).fetchone()[0] == 1
        checkpoint_row = None
        if scope.task_id:
            checkpoint_row = connection.execute(
                "SELECT o.* FROM event_observations o JOIN events e ON e.id=o.event_id WHERE "
                + where
                + " AND json_type(o.payload_json,'$.checkpoint')='object' ORDER BY o.seq DESC LIMIT 1",
                params,
            ).fetchone()
        open_tasks = None if scope.task_id else [
            task for task in _task_states(connection, identities, scope, None) if task["state"] in OPEN_TASK_STATES
        ][:OPEN_TASK_LIMIT]
        marks = curation.marks(connection)
        facts = connection.execute(
            """SELECT f.* FROM current_facts f JOIN events e ON e.id=f.event_id
            WHERE """ + fact_where + """
            AND e.visibility != 'raw_only'
            ORDER BY """ + ("(f.task_id IS NULL)," if scope.task_id else "") + """f.recorded_at_utc DESC,f.id LIMIT ?""",
            (*fact_params, limit + 1),
        ).fetchall()
    def marked(event_id: str | None) -> dict[str, Any]:
        """What no longer holds says so here too, not only in the brief."""
        labels = marks.labels(f"event:{event_id}")
        return ({"stale": True} if "stale" in labels else {}) | (
            {"replaced_by": labels["replaced_by"]} if "replaced_by" in labels else {})

    checkpoint = _observation(checkpoint_row) if checkpoint_row else None
    context = {
        "project": scope.project,
        "task_id": scope.task_id,
        "checkpoint": checkpoint | marked(checkpoint["event_id"]) if checkpoint else None,
        "changes": [
            {
                key: value
                for key, value in _observation(row).items()
                if key != "checkpoint"
            } | marked(row["event_id"])
            for row in rows
        ],
        "has_more": more,
        "cursor": _encode_cursor(scope, next_seq),
        "has_older": has_older,
        "before": _encode_cursor(scope, rows[0]["seq"]) if rows and has_older else None,
        "facts_has_more": len(facts) > limit,
        "current_facts": [
            {
                "id": f["id"],
                "slot": f["slot_key"],
                "value": f["value_key"],
                "text": f["fact_text"],
                "agent": f["attributed_to"],
                "recorded_at_utc": f["recorded_at_utc"],
                **{key: f[key] for key in FACT_SCOPE},
                **marked(f["event_id"]),
            }
            for f in facts[:limit]
        ],
    }
    if open_tasks is not None:
        context["open_tasks"] = open_tasks
    return context


def event_provenance(config, event_id: str, *, limit: int = 5) -> dict:
    """Bounded evidence for a recall hit, including independent confirmations."""
    with open_connection(config) as connection:
        rows = connection.execute(
            """SELECT * FROM event_observations WHERE event_id=? AND visibility != 'raw_only'
            ORDER BY seq DESC LIMIT ?""",
            (event_id, limit),
        ).fetchall()
        facts = connection.execute(
            """SELECT id,slot_key,value_key,status,kind FROM facts
            WHERE event_id=? ORDER BY recorded_at_utc DESC LIMIT ?""",
            (event_id, limit),
        ).fetchall()
        # Over every visible observation, not only the ones listed: what stands
        # behind the event (agents under their canonical names, archived files).
        visible = "o.visibility != 'raw_only' AND e.visibility != 'raw_only'"
        actors = [row[0] for row in connection.execute(
            "SELECT DISTINCT o.actor FROM event_observations o JOIN events e ON e.id = o.event_id "
            "WHERE o.event_id=? AND " + visible,
            (event_id,))]
        archived = connection.execute(
            "SELECT EXISTS (SELECT 1 FROM event_observations o JOIN events e ON e.id = o.event_id, "
            "json_each(o.payload_json,'$.evidence') item WHERE o.event_id=? "
            "AND json_extract(item.value,'$.status')='archived' AND " + visible + ")",
            (event_id,)).fetchone()[0] == 1
    return {
        "summary": {
            "agents": len({config.identities.agent(actor) for actor in actors if actor}),
            "archived_evidence": archived,
        },
        "observations": [
            {
                key: value
                for key, value in _observation(row).items()
                if key
                not in {
                    "text",
                    "why",
                    "checkpoint",
                    "event_id",
                    "project",
                    "domain",
                    "task_id",
                }
            }
            for row in rows
        ],
        "facts": [
            {
                "id": f["id"],
                "slot": f["slot_key"],
                "value": f["value_key"],
                "status": f["status"],
                "kind": f["kind"],
            }
            for f in facts
        ],
    }
