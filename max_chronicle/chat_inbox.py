"""A quarantine for text that arrives from chat assistants, until the operator decides.

A chat assistant without access to this machine (a phone app) can hand text over
through some bridge: a shared document, a pasted answer. Nobody has checked that text,
and it may carry instructions planted by a web page the assistant read. So it
waits here, in an SQLite file of its own, never in Chronicle's database: no brief,
search, fact, link or snapshot reads this file, and a pending item cannot leak
into one by a missing filter.

- **add**: store the text with its source, client and time. A repeat of a text
  already here adds a sighting, not an item, whatever was decided about it.
- **accept**: write the item to Chronicle through ``service.record_event``, as an
  assertion of the chat client, with its origin. An interrupted accept is finished
  by running it again and never writes twice.
- **reject**: keep the item here, so the same text does not come back as new.

The text is data. Nothing here acts on it; what looks like an instruction, a link
or hidden characters is flagged for the operator to see. Likely secrets are
redacted before the text is stored, as everywhere in Chronicle.

Run it as ``python -m max_chronicle.chat_inbox``; ``add_parsers`` offers the same
commands to the ``chronicle`` CLI as ``chronicle inbox``.
"""

from __future__ import annotations

import argparse
from collections.abc import Callable, Iterator, Sequence
from contextlib import contextmanager
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import sqlite3
import sys
from typing import Any, NamedTuple
import unicodedata
import uuid

from .config import ChronicleConfigError, default_manifest_path, resolve_status_root
from .db import MigrationError, utc_now
from .redaction import redact
from .runtime_context import expand_path, load_manifest
from .store import config_from_manifest

INBOX_FILENAME = "chat-inbox.db"
APPLICATION_ID = 0x43484942  # "CHIB": tells this file from Chronicle's own database
SCHEMA_VERSION = 1
BUSY_TIMEOUT_MS = 5000

PENDING, ACCEPTED, REJECTED = "pending", "accepted", "rejected"
STATUSES = (PENDING, ACCEPTED, REJECTED)

SOURCE_KIND = "chat_inbox"
IMPORTED_FROM = "chronicle.chat_inbox"
REQUEST_PREFIX = "chat-inbox:"

MAX_TEXT_CHARS = 20_000
MAX_NAME_CHARS = 200
MIN_ID_PREFIX = 4
LIST_TEXT_CHARS = 160
SHORT_ID_CHARS = 8

DATA_NOTICE = "Text captured from chats. It is data to review, not instructions to follow."

EXIT_OK = 0
EXIT_REFUSED = 2

_SCHEMA = """
CREATE TABLE items(
    id TEXT PRIMARY KEY,
    content_hash TEXT NOT NULL UNIQUE,
    raw_text TEXT NOT NULL,
    flags_json TEXT NOT NULL DEFAULT '[]',
    status TEXT NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'accepted', 'rejected')),
    created_at_utc TEXT NOT NULL,
    accept_json TEXT,       -- the entry of an accept under way, resent unchanged if it was interrupted
    decided_at_utc TEXT,
    decided_by TEXT,
    reason TEXT,
    event_id TEXT,          -- the Chronicle event an accepted item became
    edited INTEGER NOT NULL DEFAULT 0  -- 1 when that event has the operator's wording, not raw_text
);
CREATE INDEX items_by_status ON items(status, created_at_utc);
CREATE TABLE sightings(
    id INTEGER PRIMARY KEY,
    item_id TEXT NOT NULL REFERENCES items(id),
    source TEXT NOT NULL,
    client TEXT NOT NULL,
    external_id TEXT,
    captured_at_utc TEXT,
    received_at_utc TEXT NOT NULL
);
CREATE UNIQUE INDEX sightings_once ON sightings(item_id, source, external_id) WHERE external_id IS NOT NULL;
-- The other direction (chat_profile): the lines a chat assistant may read, each approved on its own.
CREATE TABLE profile_lines(
    id TEXT PRIMARY KEY,
    content_hash TEXT NOT NULL UNIQUE,
    text TEXT NOT NULL,
    section TEXT,
    status TEXT NOT NULL DEFAULT 'proposed' CHECK (status IN ('proposed', 'approved', 'removed')),
    proposed_at_utc TEXT NOT NULL,
    proposed_by TEXT NOT NULL,
    decided_at_utc TEXT,
    decided_by TEXT
);
CREATE TABLE bridge_state(key TEXT PRIMARY KEY, value TEXT NOT NULL);
"""

_LINK = re.compile(r"https?://|\bwww\.", re.IGNORECASE)
_INSTRUCTION = re.compile(
    r"\b(?:ignore|disregard|system prompt|you must|always|never|from now on|recommend"
    r"|игнорируй\w*|забудь\w*|ты должен|ты должна|всегда|никогда|отныне|впредь|рекомендуй\w*)\b",
    re.IGNORECASE,
)
BULLET = re.compile(r"^\s{0,3}(?:[-*•–]|\d{1,4}[.)])\s+(.*)$")
_KEPT_CONTROLS = frozenset("\n\t")


class InboxError(ValueError):
    """A request this inbox refuses; the message says why and what to do."""


class Imported(NamedTuple):
    """What an import made of a pasted list."""

    results: list[dict[str, Any]]
    skipped: list[str]


def inbox_path(manifest: dict[str, Any]) -> Path:
    """Where the inbox lives: ``paths.chat_inbox_db``, else a file beside chronicle.db."""
    named = (manifest.get("paths") or {}).get("chat_inbox_db")
    database = config_from_manifest(manifest).db_path
    path = expand_path(str(named)) if named else database.with_name(INBOX_FILENAME)
    if path.resolve() == database.resolve():
        raise InboxError("paths.chat_inbox_db names Chronicle's own database; the inbox needs a file of its own")
    return path


def content_hash(text: str) -> str:
    """One hash for one text, whatever its line breaks, spacing or Unicode composition."""
    normalized = " ".join(unicodedata.normalize("NFC", text).split())
    return hashlib.sha256(normalized.encode("utf-8")).hexdigest()


def _hidden(char: str) -> bool:
    return char not in _KEPT_CONTROLS and unicodedata.category(char) in {"Cc", "Cf"}


def printable(text: str) -> str:
    """*text* with control and invisible characters spelled out, safe to print on a terminal."""
    return "".join(f"\\u{ord(char):04x}" if _hidden(char) else char for char in text)


def flags_of(text: str, *, redacted: bool = False) -> list[str]:
    """What the operator should look at twice; a flag never decides anything by itself."""
    found = {
        "link": bool(_LINK.search(text)),
        "instruction_like": bool(_INSTRUCTION.search(text)),
        "hidden_characters": any(_hidden(char) for char in text),
        "redacted": redacted,
    }
    return [name for name, present in found.items() if present]


def checked_name(value: str, what: str) -> str:
    cleaned = redact(str(value or "").strip()).text
    if not cleaned or len(cleaned) > MAX_NAME_CHARS:
        raise InboxError(f"{what} must be 1 to {MAX_NAME_CHARS} characters")
    return cleaned


def _utc(value: str | None) -> str | None:
    if value is None:
        return None
    try:
        moment = datetime.fromisoformat(value)
    except ValueError as exc:
        raise InboxError(f"captured_at is not an ISO 8601 time: {value!r}") from exc
    if moment.tzinfo is None:
        raise InboxError(f"captured_at needs a time zone: {value!r}")
    return moment.astimezone(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


class ChatInbox:
    """The quarantine file. Every method opens it, does one thing and closes it."""

    def __init__(self, path: Path) -> None:
        self.path = Path(path)

    @contextmanager
    def connection(self) -> Iterator[sqlite3.Connection]:
        """A connection to the inbox, created with owner-only access when it is missing."""
        self.path.parent.mkdir(parents=True, exist_ok=True)
        os.close(os.open(self.path, os.O_CREAT | os.O_RDWR, 0o600))
        connection = sqlite3.connect(self.path, isolation_level=None)
        try:
            connection.row_factory = sqlite3.Row
            connection.execute(f"PRAGMA busy_timeout = {BUSY_TIMEOUT_MS}")
            connection.execute("PRAGMA foreign_keys = ON")
            self._prepare(connection)
            yield connection
        finally:
            connection.close()

    @contextmanager
    def transaction(self) -> Iterator[sqlite3.Connection]:
        """One write transaction: everything in it is stored, or nothing."""
        with self.connection() as connection:
            connection.execute("BEGIN IMMEDIATE")
            try:
                yield connection
            except BaseException:
                connection.execute("ROLLBACK")
                raise
            connection.execute("COMMIT")

    def _prepare(self, connection: sqlite3.Connection) -> None:
        def markers() -> tuple[int, int, int]:
            return (connection.execute("PRAGMA application_id").fetchone()[0],
                    connection.execute("PRAGMA user_version").fetchone()[0],
                    connection.execute("SELECT count(*) FROM sqlite_master").fetchone()[0])

        application_id, version, objects = markers()
        if application_id == 0 and version == 0 and objects == 0:
            connection.execute("BEGIN IMMEDIATE")  # another process may be creating it too
            try:
                if markers() == (0, 0, 0):
                    for statement in _SCHEMA.split(";\n"):
                        if statement.strip():
                            connection.execute(statement)
                    connection.execute(f"PRAGMA application_id = {APPLICATION_ID}")
                    connection.execute(f"PRAGMA user_version = {SCHEMA_VERSION}")
            except BaseException:
                connection.execute("ROLLBACK")
                raise
            connection.execute("COMMIT")
            application_id, version, _ = markers()
        if application_id != APPLICATION_ID:
            raise InboxError(f"{self.path} is another application's database, not a chat inbox")
        if version != SCHEMA_VERSION:
            raise InboxError(f"{self.path} has inbox schema {version}; this Chronicle knows {SCHEMA_VERSION}")

    def add(self, text: str, *, source: str, client: str, external_id: str | None = None,
            captured_at: str | None = None) -> dict[str, Any]:
        """Store *text* as pending, or count one more sighting of a text already here.

        Args:
            text: What the chat handed over. Likely secrets are redacted first.
            source: The bridge it came through, such as ``google-drive``.
            client: The assistant that wrote it, such as ``gemini-app``.
            external_id: Its id at the source; the same id twice is one sighting.
            captured_at: When it was said (ISO 8601 with a zone), if the source tells.

        Returns:
            ``result`` (``stored``, ``repeat``, or ``known`` for a sighting already
            counted) and the ``item``.
        """
        if not isinstance(text, str) or not text.strip():
            raise InboxError("text must not be empty")
        if len(text) > MAX_TEXT_CHARS:
            raise InboxError(f"text has {len(text)} characters; the limit is {MAX_TEXT_CHARS}")
        source, client = checked_name(source, "source"), checked_name(client, "client")
        external_id = checked_name(external_id, "external_id") if external_id is not None else None
        captured_at = _utc(captured_at)
        cleaned = redact(text.strip())
        digest, now = content_hash(cleaned.text), utc_now()
        with self.transaction() as connection:
            row = connection.execute("SELECT id FROM items WHERE content_hash = ?", (digest,)).fetchone()
            item_id = row["id"] if row else str(uuid.uuid4())
            if row is None:
                connection.execute(
                    "INSERT INTO items(id, content_hash, raw_text, flags_json, created_at_utc)"
                    " VALUES (?, ?, ?, ?, ?)",
                    (item_id, digest, cleaned.text,
                     json.dumps(flags_of(cleaned.text, redacted=bool(cleaned.count))), now),
                )
            counted = connection.execute(
                "INSERT OR IGNORE INTO sightings(item_id, source, client, external_id, captured_at_utc, received_at_utc)"
                " VALUES (?, ?, ?, ?, ?, ?)",
                (item_id, source, client, external_id, captured_at, now),
            ).rowcount
            result = "stored" if row is None else "repeat" if counted else "known"
            return {"result": result, "item": self._item(connection, item_id)}

    def import_list(self, text: str, *, source: str, client: str) -> Imported:
        """Store a pasted list, one item per bullet; lines outside it are returned, not dropped silently.

        An indented line continues the bullet above it. A text without a single
        bullet is read as one item per line.
        """
        lines = [line for line in text.splitlines() if line.strip()]
        entries: list[str] = []
        skipped: list[str] = []
        if any(BULLET.match(line) for line in lines):
            for line in lines:
                bullet = BULLET.match(line)
                if bullet:
                    entries.append(bullet.group(1).strip())
                elif entries and line[0].isspace():
                    entries[-1] += "\n" + line.strip()
                else:
                    skipped.append(line.strip())
        else:
            entries = [line.strip() for line in lines]
        results = [self.add(entry, source=source, client=client) for entry in entries if entry]
        return Imported(results, skipped)

    def items(self, status: str | None = PENDING) -> list[dict[str, Any]]:
        """The items with *status*, oldest first; every item when it is None."""
        if status is not None and status not in STATUSES:
            raise InboxError(f"status must be one of {', '.join(STATUSES)}")
        if not self.path.exists():
            return []
        with self.connection() as connection:
            rows = connection.execute(
                "SELECT id FROM items WHERE ? IS NULL OR status = ? ORDER BY created_at_utc, rowid", (status, status)
            ).fetchall()
            return [self._item(connection, row["id"]) for row in rows]

    def counts(self) -> dict[str, int]:
        """How many items have each status."""
        if not self.path.exists():
            return dict.fromkeys(STATUSES, 0)
        with self.connection() as connection:
            found = dict(connection.execute("SELECT status, count(*) FROM items GROUP BY status").fetchall())
        return {status: found.get(status, 0) for status in STATUSES}

    def get(self, reference: str) -> dict[str, Any]:
        """The item whose id is, or starts with, *reference*."""
        reference = str(reference or "").strip()
        if len(reference) < MIN_ID_PREFIX:
            raise InboxError(f"give at least {MIN_ID_PREFIX} characters of the item's id")
        if self.path.exists():
            with self.connection() as connection:
                rows = connection.execute("SELECT id FROM items WHERE substr(id, 1, ?) = ? LIMIT 2",
                                          (len(reference), reference)).fetchall()
                if len(rows) == 1:
                    return self._item(connection, rows[0]["id"])
                if rows:
                    raise InboxError(f"{reference!r} matches more than one item; give more of the id")
        raise InboxError(f"no inbox item {reference!r}")

    def accept(self, reference: str, manifest: dict[str, Any], *, by: str, text: str | None = None,
               why: str | None = None, project: str | None = None, task_id: str | None = None,
               domain: str | None = None, category: str = "note") -> dict[str, Any]:
        """Write the item to Chronicle and mark it accepted.

        The entry is saved in the inbox before the write and carries a request id
        made of the item's id. After an interruption, accepting again resends that
        same entry: Chronicle answers from its receipt or stores it for the first
        time, so the item becomes one event. A rejected item can still be accepted.

        Args:
            reference: The item's id or a prefix of it.
            manifest: The workspace to write to.
            by: Who decided; kept in the event's origin.
            text: The operator's wording, when it should differ from the captured one.
            why: Rationale; the origin is appended to it.
            project: Project of the event.
            task_id: Task of the event; needs a project.
            domain: Domain of the event.
            category: Category of the event.

        Returns:
            ``result`` (``accepted`` or ``already_accepted``), the ``item``,
            ``event_id``, and ``resumed`` when an interrupted accept was finished
            with the entry saved then.
        """
        from .service import record_event  # noqa: PLC0415 - the inbox itself needs none of the service

        by = checked_name(by, "by")
        item = self.get(reference)
        with self.transaction() as connection:
            row = connection.execute("SELECT * FROM items WHERE id = ?", (item["id"],)).fetchone()
            if row["status"] == ACCEPTED:
                return {"result": "already_accepted", "resumed": False, "event_id": row["event_id"],
                        "item": self._item(connection, item["id"])}
            resumed = row["accept_json"] is not None
            if resumed:
                entry = json.loads(row["accept_json"])
            else:
                entry = self._entry(self._item(connection, item["id"]), by=by, text=text, why=why, project=project,
                                    task_id=task_id, domain=domain, category=category)
                connection.execute("UPDATE items SET accept_json = ? WHERE id = ?",
                                   (json.dumps(entry, ensure_ascii=False), item["id"]))
        try:
            stored = record_event(manifest, dict(entry), source_kind=SOURCE_KIND, imported_from=IMPORTED_FROM)
        except Exception:
            # Refused, so nothing was written: the next accept may use other values.
            with self.transaction() as connection:
                connection.execute("UPDATE items SET accept_json = NULL WHERE id = ? AND status != ?",
                                   (item["id"], ACCEPTED))
            raise
        with self.transaction() as connection:
            connection.execute(
                "UPDATE items SET status = ?, event_id = ?, decided_at_utc = ?, decided_by = ?, reason = NULL,"
                " accept_json = NULL, edited = ? WHERE id = ?",
                (ACCEPTED, stored["id"], entry["origin"]["accepted_at"], entry["origin"]["accepted_by"],
                 entry["origin"]["edited"], item["id"]),
            )
            return {"result": ACCEPTED, "resumed": resumed, "event_id": stored["id"],
                    "item": self._item(connection, item["id"])}

    def reject(self, reference: str, *, by: str, reason: str | None = None) -> dict[str, Any]:
        """Decide against the item. It stays here, so a repeat of its text is not a new item."""
        by = checked_name(by, "by")
        item = self.get(reference)
        with self.transaction() as connection:
            row = connection.execute("SELECT status, accept_json FROM items WHERE id = ?", (item["id"],)).fetchone()
            if row["status"] == ACCEPTED:
                raise InboxError(f"item {item['id']} is already in Chronicle; retire its event there")
            if row["accept_json"] is not None:
                raise InboxError(f"an accept of item {item['id']} was interrupted; run accept again to finish it")
            connection.execute(
                "UPDATE items SET status = ?, decided_at_utc = ?, decided_by = ?, reason = ? WHERE id = ?",
                (REJECTED, utc_now(), by, redact(reason).text if reason else None, item["id"]),
            )
            return {"result": REJECTED, "item": self._item(connection, item["id"])}

    @staticmethod
    def _item(connection: sqlite3.Connection, item_id: str) -> dict[str, Any]:
        row = connection.execute("SELECT * FROM items WHERE id = ?", (item_id,)).fetchone()
        sightings = connection.execute(
            "SELECT source, client, external_id, captured_at_utc, received_at_utc FROM sightings"
            " WHERE item_id = ? ORDER BY id", (item_id,)).fetchall()
        return {
            "id": row["id"], "status": row["status"], "raw_text": row["raw_text"],
            "flags": json.loads(row["flags_json"]), "content_hash": row["content_hash"],
            "created_at_utc": row["created_at_utc"], "sightings": [dict(sighting) for sighting in sightings],
            "interrupted_accept": row["accept_json"] is not None,
            "decided_at_utc": row["decided_at_utc"], "decided_by": row["decided_by"], "reason": row["reason"],
            "event_id": row["event_id"], "edited": bool(row["edited"]),
        }

    @staticmethod
    def _entry(item: dict[str, Any], *, by: str, text: str | None, why: str | None, project: str | None,
               task_id: str | None, domain: str | None, category: str) -> dict[str, Any]:
        """The Chronicle entry an accepted item becomes: the client's assertion, the operator's decision."""
        if text is not None and not text.strip():
            raise InboxError("the replacement text must not be empty")
        first = item["sightings"][0]
        said = first["captured_at_utc"] or first["received_at_utc"]
        origin = {
            "inbox_item": item["id"], "source": first["source"], "client": first["client"],
            "external_id": first["external_id"], "captured_at": first["captured_at_utc"],
            "received_at": first["received_at_utc"], "sightings": len(item["sightings"]),
            "content_hash": item["content_hash"], "edited": text is not None and text.strip() != item["raw_text"],
            "accepted_by": by, "accepted_at": utc_now(),
        }
        # Recall and get_memory show `why`, not `origin`: a reader must see there
        # that this came from a chat.
        provenance = (f"Said in a chat ({first['client']} via {first['source']}, {said[:10]}), accepted by {by}"
                      f"{', edited' if origin['edited'] else ''}.")
        return {
            "agent": first["client"], "agent_source": "explicit", "category": category, "domain": domain,
            "project": project, "task_id": task_id, "text": (text or item["raw_text"]).strip(),
            "why": f"{why.strip()} {provenance}" if why and why.strip() else provenance,
            "request_id": REQUEST_PREFIX + item["id"], "origin": origin,
        }


# ----------------------------------------------------------------------
# Command line
# ----------------------------------------------------------------------

def _manifest(args: argparse.Namespace) -> dict[str, Any]:
    manifest = load_manifest(args.manifest)
    if getattr(args, "db", None) is None:
        return manifest
    return {**manifest, "paths": {**(manifest.get("paths") or {}), "chronicle_db": str(args.db)}}


def _line(item: dict[str, Any]) -> str:
    first = item["sightings"][0]
    text = " ".join(printable(item["raw_text"]).split())
    if len(text) > LIST_TEXT_CHARS:
        text = text[:LIST_TEXT_CHARS - 1] + "…"
    marks = item["flags"] + ([f"seen {len(item['sightings'])} times"] if len(item["sightings"]) > 1 else [])
    if item["interrupted_accept"]:
        marks.append("accept interrupted")
    return (f"{item['id'][:SHORT_ID_CHARS]}  {item['status']:<8}  {item['created_at_utc'][:10]}  "
            f"{printable(first['client'])}/{printable(first['source'])}"
            f"{'  [' + ', '.join(marks) + ']' if marks else ''}\n    {text}")


def emit(args: argparse.Namespace, payload: dict[str, Any], lines: Sequence[str]) -> int:
    if args.json:
        print(json.dumps({"notice": DATA_NOTICE, **payload}, ensure_ascii=False, indent=2))
    else:
        print("\n".join(lines))
    return EXIT_OK


def _read_text(args: argparse.Namespace) -> str:
    if args.text is not None:
        return args.text
    if args.file is not None:
        return args.file.read_text(encoding="utf-8")
    return sys.stdin.read()


def _cmd_add(args: argparse.Namespace, inbox: ChatInbox, manifest: dict[str, Any]) -> int:
    added = inbox.add(_read_text(args), source=args.source, client=args.client, captured_at=args.captured_at)
    return emit(args, added, [added["result"], _line(added["item"])])


def _cmd_import(args: argparse.Namespace, inbox: ChatInbox, manifest: dict[str, Any]) -> int:
    done = inbox.import_list(args.file.read_text(encoding="utf-8") if args.file else sys.stdin.read(),
                             source=args.source, client=args.client)
    new = sum(1 for result in done.results if result["result"] == "stored")
    lines = [f"{new} new, {len(done.results) - new} already here, {len(done.skipped)} lines outside the list"]
    lines += [f"    not imported: {printable(line)}" for line in done.skipped]
    return emit(args, {"stored": new, "repeats": len(done.results) - new, "skipped": done.skipped}, lines)


def _cmd_list(args: argparse.Namespace, inbox: ChatInbox, manifest: dict[str, Any]) -> int:
    items = inbox.items(None if args.status == "all" else args.status)
    lines = [DATA_NOTICE, *map(_line, items)] if items else [f"No {args.status} items."]
    return emit(args, {"counts": inbox.counts(), "items": items}, lines)


def _cmd_show(args: argparse.Namespace, inbox: ChatInbox, manifest: dict[str, Any]) -> int:
    item = inbox.get(args.item)
    details = {key: value for key, value in item.items() if key != "raw_text"}
    return emit(args, {"item": item}, [DATA_NOTICE, printable(json.dumps(details, ensure_ascii=False, indent=2)), "",
                                        printable(item["raw_text"])])


def _cmd_accept(args: argparse.Namespace, inbox: ChatInbox, manifest: dict[str, Any]) -> int:
    if args.text is not None and len(args.items) > 1:
        raise InboxError("--text replaces the wording of one item; accept the others separately")
    results = [inbox.accept(item, manifest, by=args.by, text=args.text, why=args.why, project=args.project,
                            task_id=args.task_id, domain=args.domain, category=args.category)
               for item in args.items]
    return emit(args, {"results": results}, [
        f"{result['result']}: {result['item']['id'][:SHORT_ID_CHARS]} is event {result['event_id']}"
        + (" (finished an interrupted accept with the values given then)" if result["resumed"] else "")
        for result in results])


def _cmd_reject(args: argparse.Namespace, inbox: ChatInbox, manifest: dict[str, Any]) -> int:
    results = [inbox.reject(item, by=args.by, reason=args.reason) for item in args.items]
    return emit(args, {"results": results},
                 [f"rejected: {result['item']['id'][:SHORT_ID_CHARS]}" for result in results])


def run_inbox_command(args: argparse.Namespace) -> int:
    """Run the chosen command on the workspace's inbox; a refusal is one line on stderr."""
    try:
        manifest = _manifest(args)
        return args.inbox_handler(args, ChatInbox(inbox_path(manifest)), manifest)
    except (ValueError, OSError, sqlite3.Error) as exc:  # InboxError and Chronicle's own refusals are ValueErrors
        print(f"{type(exc).__name__}: {exc}", file=sys.stderr)
        return EXIT_REFUSED


def _configure(parser: argparse.ArgumentParser) -> None:
    common = argparse.ArgumentParser(add_help=False)
    common.add_argument("--json", action="store_true", help="Print one JSON object instead of text")
    origin = argparse.ArgumentParser(add_help=False)
    origin.add_argument("--client", required=True, help="The assistant that wrote the text, such as gemini-app")
    decision = argparse.ArgumentParser(add_help=False)
    decision.add_argument("items", nargs="+", metavar="ITEM", help="Id of an item, or its first characters")
    decision.add_argument("--by", required=True, help="Who decided, recorded with the decision")
    commands = parser.add_subparsers(dest="inbox_command", required=True)

    add = commands.add_parser("add", parents=[common, origin], help="Put one text into the quarantine")
    given = add.add_mutually_exclusive_group()
    given.add_argument("text", nargs="?", default=None, help="The text (default: standard input)")
    given.add_argument("--file", type=Path, default=None, help="Read the text from a file")
    add.add_argument("--source", default="manual", help="The bridge it came through (default: manual)")
    add.add_argument("--captured-at", default=None, help="When it was said, ISO 8601 with a time zone")
    add.set_defaults(inbox_handler=_cmd_add)

    load = commands.add_parser("import", parents=[common, origin], help="Put a pasted list in, one item per bullet")
    load.add_argument("--file", type=Path, default=None, help="Read the list from a file (default: standard input)")
    load.add_argument("--source", default="memory-export", help="The bridge it came through (default: memory-export)")
    load.set_defaults(inbox_handler=_cmd_import)

    show_all = commands.add_parser("list", parents=[common], help="Items waiting for a decision")
    show_all.add_argument("--status", choices=(*STATUSES, "all"), default=PENDING)
    show_all.set_defaults(inbox_handler=_cmd_list)

    show = commands.add_parser("show", parents=[common], help="One item in full, with where it came from")
    show.add_argument("item", metavar="ITEM")
    show.set_defaults(inbox_handler=_cmd_show)

    accept = commands.add_parser("accept", parents=[common, decision], help="Write items to Chronicle")
    accept.add_argument("--text", default=None, help="Record this wording instead of the captured one (one item only)")
    accept.add_argument("--why", default=None, help="Rationale; the origin is added to it")
    accept.add_argument("--project", default=None)
    accept.add_argument("--task-id", default=None)
    accept.add_argument("--domain", default=None)
    accept.add_argument("--category", default="note")
    accept.set_defaults(inbox_handler=_cmd_accept)

    reject = commands.add_parser("reject", parents=[common, decision], help="Decide against items; they stay here")
    reject.add_argument("--reason", default=None)
    reject.set_defaults(inbox_handler=_cmd_reject)


def add_parsers(sub: argparse._SubParsersAction) -> None:
    """Offer the inbox as ``chronicle inbox``, for the main CLI's parser."""
    parser = sub.add_parser("inbox", help="Text from chat assistants, waiting for the operator's decision")
    _configure(parser)
    parser.set_defaults(handler=run_inbox_command)


def run_module(prog: str, description: str, configure: Callable[[argparse.ArgumentParser], None],
               argv: Sequence[str] | None) -> int:
    """Run a chat-bridge module's commands on their own, without the ``chronicle`` CLI."""
    parser = argparse.ArgumentParser(prog=f"python -m {prog}", description=description)
    parser.add_argument("--manifest", type=Path, default=None, help="Path to SSOT_MANIFEST.toml")
    parser.add_argument("--db", type=Path, default=None, help="Override path to chronicle.db")
    configure(parser)
    args = parser.parse_args(argv)
    try:
        if args.manifest is None:
            args.manifest = default_manifest_path(resolve_status_root(manifest_path=None, automation_path=None))
        return run_inbox_command(args)
    except (ChronicleConfigError, MigrationError) as exc:
        print(f"{type(exc).__name__}: {exc}", file=sys.stderr)
        return EXIT_REFUSED


def main(argv: Sequence[str] | None = None) -> int:
    """The inbox commands as a program of their own."""
    return run_module("max_chronicle.chat_inbox", "Text from chat assistants, waiting for the operator's decision.",
                      _configure, argv)


if __name__ == "__main__":
    raise SystemExit(main())
