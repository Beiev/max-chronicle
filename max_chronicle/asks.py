"""A question only the operator can settle, asked in a record with the answer its author would give.

An agent that finds two records at odds, or work that waits for a word of the
operator, puts an ``ask`` in what it records: one short question, the answer it
suggests, and what the memory should do when the operator agrees
(``if_agreed``): put records out of date, close tasks, let a project rest.
Without that, the answer is only recorded, for the agent that carries it out.

The question waits on the operator's page (``waiting``), nowhere else: no brief
and no search tells an agent that something is unsettled. It stops waiting once
it is answered, once its own record is replaced or marked stale, or once nothing
is left of what it would change.
"""

from __future__ import annotations

import sqlite3
from typing import Annotated, Any

from pydantic import BaseModel, ConfigDict, Field, model_validator

from . import links
from .identity import Registry, fold

Named = Annotated[str, Field(min_length=1, max_length=400)]


class Agreed(BaseModel):
    """What the memory does by itself when the operator agrees: one of replace, close, rest."""

    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    replace: list[Named] = Field(default=[], max_length=links.MAX_LINKS, description="Event ids that no longer hold.")
    by: str = Field(default="", max_length=200,
                    description="The event that holds instead; empty: this record, whose text then says in full what holds.")
    close: list[Named] = Field(default=[], max_length=200, description="Finished tasks: task_id or project/task_id.")
    rest: str = Field(default="", max_length=200, description="A project on hold: its tasks sleep until worked on again.")

    @model_validator(mode="after")
    def _one(self) -> "Agreed":
        if sum(map(bool, (self.replace, self.close, self.rest))) != 1:
            raise ValueError("if_agreed takes one of replace, close and rest")
        if self.by and not self.replace:
            raise ValueError("by goes with replace")
        return self


class Ask(BaseModel):
    """Answered with one press on the operator's page."""

    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    question: str = Field(min_length=1, max_length=200, description="Short, in the operator's language.")
    suggest: str = Field(min_length=1, max_length=40, description="Your answer as a button: up to four words.")
    other: str = Field(default="", max_length=40, description="The other answer; empty: leave as is, or with replace: the old records hold.")
    was: str = Field(default="", max_length=300, description="With replace: what the old records say, one sentence.")
    now: str = Field(default="", max_length=300, description="With replace: what holds, one sentence.")
    if_agreed: Agreed | None = Field(default=None, description="Empty: the answer is recorded for the agent that carries it out.")


def validate(value: Any) -> dict[str, Any]:
    """The ask as stored: only what was given."""
    return Ask.model_validate(value).model_dump(exclude_none=True, exclude_defaults=True)


def find_task(name: str, project: str | None, tasks: dict[tuple[str | None, str], dict], identities: Registry) -> dict | None:
    """The task *name* means: an id of *project*, or project/task_id (an id may hold a slash itself)."""
    if (task := tasks.get((identities.project(project), fold(name)))) is not None:
        return task
    owner, separator, task_id = name.partition("/")
    return tasks.get((identities.project(owner), fold(task_id))) if separator else None


def by_name(states: list[dict], identities: Registry) -> dict[tuple[str | None, str], dict]:
    return {(identities.project(task["project"]), fold(task["task_id"])): task for task in states}


def _outdated(connection: sqlite3.Connection, agreed: dict[str, Any], *, repeated: bool) -> None:
    """Put whole ids in ``replace`` and ``by``, and refuse what the operator's agreement could not carry out."""
    from . import curation  # noqa: PLC0415 - curation reads what this module defines

    def place(target: str) -> int:
        return connection.execute("SELECT rowid FROM events WHERE id = ?", (target.partition(":")[2],)).fetchone()[0]

    for key, values in (("replace", agreed["replace"]), ("by", [agreed["by"]] if agreed.get("by") else [])):
        found = list(dict.fromkeys(links.resolve(connection, value) for value in values))
        if any(not target.startswith("event:") for target in found):
            raise ValueError(f"if_agreed.{key} names events: a fact is replaced with fact.supersedes, a note is its owner's file")
        if found:
            agreed[key] = found if key == "replace" else found[0]
    if repeated:
        return
    replaced = curation.marks(connection).replaced
    for target in agreed["replace"]:
        if target == agreed.get("by") or (agreed.get("by") and place(target) >= place(agreed["by"])):
            raise ValueError(f"{target} is not older than {agreed['by']}: by names the newer record")
        if target in replaced:
            raise ValueError(f"event:{replaced[target].by} replaced {target} already: nothing to ask")
        held = links.held_fact(connection, target)
        if held is not None:
            raise ValueError(f"{target} holds the current fact {held['slot_key']}: ask without if_agreed, and set the fact "
                             "once the operator has answered")


def resolve_entry(connection: sqlite3.Connection, entry: dict[str, Any], identities: Registry, *, repeated: bool = False) -> None:
    """Put whole names in the entry's ask and check that agreeing to it would change something.

    *repeated*: the request is a retry of one that may be stored already, and
    what it asks about may have been settled since.
    """
    from .memory import OPEN_TASK_STATES, task_states  # noqa: PLC0415 - memory validates with this module

    agreed = entry["ask"].get("if_agreed") or {}
    if agreed.get("replace"):
        _outdated(connection, agreed, repeated=repeated)
    if not (agreed.get("close") or agreed.get("rest")):
        return
    states = task_states(connection, identities)
    if agreed.get("close"):
        tasks = by_name(states, identities)
        found = {name: find_task(name, entry.get("project"), tasks, identities) for name in agreed["close"]}
        if unknown := [name for name, task in found.items() if task is None]:
            raise ValueError(f"no such task: {', '.join(unknown[:5])}; name a task_id of this project, or project/task_id")
        agreed["close"] = [f"{task['project']}/{task['task_id']}" for task in found.values() if task]
    else:
        agreed["rest"] = identities.project(agreed["rest"])
        if not repeated and not any(task["project"] == agreed["rest"] and task["state"] in OPEN_TASK_STATES for task in states):
            raise ValueError(f"{agreed['rest']} has no task at work: nothing to ask")
