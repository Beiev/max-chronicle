"""The "about me" page a chat assistant may read: only lines the operator approved, one by one.

Nothing is taken from Chronicle by itself. Someone proposes a line, the operator
approves that exact text, and ``render`` puts together the approved lines and
nothing else. A changed line is a new line with its own approval. Taking a line
back removes it from the next version of the page.

The lines live beside the quarantine, in the chat bridge's own file. What is
published leaves this machine: a line with a likely secret is refused, not
redacted, so that nobody approves a text other than the one that is sent.

Run it as ``python -m max_chronicle.chat_profile``.
"""

from __future__ import annotations

import argparse
from collections.abc import Sequence
import sqlite3
from typing import Any
import uuid

from .chat_inbox import (
    MIN_ID_PREFIX,
    SHORT_ID_CHARS,
    ChatInbox,
    InboxError,
    checked_name,
    content_hash,
    emit,
    printable,
    run_module,
)
from .db import utc_now
from .redaction import redact

PROPOSED, APPROVED, REMOVED = "proposed", "approved", "removed"
LINE_STATUSES = (PROPOSED, APPROVED, REMOVED)
MAX_LINE_CHARS = 500
DEFAULT_TITLE = "About me"


class ChatProfile:
    """The allowlist of lines and the page made of it."""

    def __init__(self, inbox: ChatInbox) -> None:
        self.inbox = inbox

    def propose(self, text: str, *, by: str, section: str | None = None) -> dict[str, Any]:
        """Put a line forward. It is not on the page until it is approved.

        Args:
            text: One line, as it would be published.
            by: Who proposes it.
            section: Heading to put it under, if any.

        Returns:
            The line, with the status it already had when the same text is known;
            a removed line is proposed anew.
        """
        line = " ".join(str(text or "").split())
        if not line or len(line) > MAX_LINE_CHARS:
            raise InboxError(f"a profile line must be 1 to {MAX_LINE_CHARS} characters")
        if redact(line).count:
            raise InboxError("the line looks like it holds a secret; a published page must not")
        if printable(line) != line:
            raise InboxError("the line holds invisible or control characters; type it again")
        by, digest, now = checked_name(by, "by"), content_hash(line), utc_now()
        section = checked_name(" ".join(section.split()), "section") if section else None
        with self.inbox.transaction() as connection:
            row = connection.execute("SELECT * FROM profile_lines WHERE content_hash = ?", (digest,)).fetchone()
            if row is None:
                connection.execute(
                    "INSERT INTO profile_lines(id, content_hash, text, section, proposed_at_utc, proposed_by)"
                    " VALUES (?, ?, ?, ?, ?, ?)", (str(uuid.uuid4()), digest, line, section, now, by))
            elif row["status"] == REMOVED:
                connection.execute(
                    "UPDATE profile_lines SET status = ?, section = ?, proposed_at_utc = ?, proposed_by = ?,"
                    " decided_at_utc = NULL, decided_by = NULL WHERE id = ?", (PROPOSED, section, now, by, row["id"]))
            return dict(connection.execute("SELECT * FROM profile_lines WHERE content_hash = ?", (digest,)).fetchone())

    def approve(self, reference: str, *, by: str) -> dict[str, Any]:
        """Let this exact line onto the page."""
        return self._decide(reference, APPROVED, by=by, allowed=(PROPOSED, APPROVED))

    def remove(self, reference: str, *, by: str) -> dict[str, Any]:
        """Take a line off the page, or turn a proposal down."""
        return self._decide(reference, REMOVED, by=by, allowed=LINE_STATUSES)

    def lines(self, status: str | None = None) -> list[dict[str, Any]]:
        """The lines with *status* in the order they were proposed; all of them when it is None."""
        if status is not None and status not in LINE_STATUSES:
            raise InboxError(f"status must be one of {', '.join(LINE_STATUSES)}")
        if not self.inbox.path.exists():
            return []
        with self.inbox.connection() as connection:
            return [dict(row) for row in connection.execute(
                "SELECT * FROM profile_lines WHERE ? IS NULL OR status = ? ORDER BY proposed_at_utc, rowid",
                (status, status))]

    def render(self, title: str = DEFAULT_TITLE) -> str:
        """The page as plain text: the title, the day of the last decision, the approved lines by section."""
        # A page whose last line was taken back changed on that day too.
        decided = [line["decided_at_utc"] for line in self.lines() if line["status"] in (APPROVED, REMOVED)]
        parts = [title, *([max(decided)[:10]] if decided else [])]
        sections: dict[str, list[str]] = {}
        for line in self.lines(APPROVED):
            sections.setdefault(line["section"] or "", []).append(f"- {line['text']}")
        for section in sorted(sections, key=lambda name: name != ""):  # lines without a heading come first
            parts += ["", *([section] if section else []), *sections[section]]
        return "\n".join(parts) + "\n"

    def state(self, key: str) -> str | None:
        """A value the bridge remembers between runs, such as the id of the published page."""
        if not self.inbox.path.exists():
            return None
        with self.inbox.connection() as connection:
            row = connection.execute("SELECT value FROM bridge_state WHERE key = ?", (key,)).fetchone()
        return row["value"] if row else None

    def remember(self, **values: str) -> None:
        """Store bridge state, all of the values or none."""
        with self.inbox.transaction() as connection:
            connection.executemany("INSERT OR REPLACE INTO bridge_state(key, value) VALUES (?, ?)", values.items())

    def _decide(self, reference: str, status: str, *, by: str, allowed: Sequence[str]) -> dict[str, Any]:
        by, reference = checked_name(by, "by"), str(reference or "").strip()
        if len(reference) < MIN_ID_PREFIX:
            raise InboxError(f"give at least {MIN_ID_PREFIX} characters of the line's id")
        with self.inbox.transaction() as connection:
            rows: list[sqlite3.Row] = connection.execute(
                "SELECT * FROM profile_lines WHERE substr(id, 1, ?) = ? LIMIT 2",
                (len(reference), reference)).fetchall()
            if len(rows) != 1:
                raise InboxError(f"{'more than one' if rows else 'no'} profile line {reference!r}")
            if rows[0]["status"] not in allowed:
                raise InboxError(f"line {reference!r} is {rows[0]['status']}; propose it again first")
            if rows[0]["status"] != status:
                connection.execute(
                    "UPDATE profile_lines SET status = ?, decided_at_utc = ?, decided_by = ? WHERE id = ?",
                    (status, utc_now(), by, rows[0]["id"]))
            return dict(connection.execute("SELECT * FROM profile_lines WHERE id = ?", (rows[0]["id"],)).fetchone())


def _shown(line: dict[str, Any]) -> str:
    section = f"[{line['section']}] " if line["section"] else ""
    return f"{line['id'][:SHORT_ID_CHARS]}  {line['status']:<8}  {section}{line['text']}"


def _cmd_propose(args: argparse.Namespace, inbox: ChatInbox, manifest: dict[str, Any]) -> int:
    line = ChatProfile(inbox).propose(args.text, by=args.by, section=args.section)
    return emit(args, {"line": line}, [_shown(line)])


def _cmd_decide(args: argparse.Namespace, inbox: ChatInbox, manifest: dict[str, Any]) -> int:
    profile = ChatProfile(inbox)
    line = (profile.approve if args.inbox_command == "approve" else profile.remove)(args.line, by=args.by)
    return emit(args, {"line": line}, [_shown(line)])


def _cmd_list(args: argparse.Namespace, inbox: ChatInbox, manifest: dict[str, Any]) -> int:
    lines = ChatProfile(inbox).lines(None if args.status == "all" else args.status)
    return emit(args, {"lines": lines}, [_shown(line) for line in lines] or [f"No {args.status} lines."])


def _cmd_preview(args: argparse.Namespace, inbox: ChatInbox, manifest: dict[str, Any]) -> int:
    page = ChatProfile(inbox).render(args.title)
    return emit(args, {"page": page}, [page.rstrip("\n")])


def _configure(parser: argparse.ArgumentParser) -> None:
    common = argparse.ArgumentParser(add_help=False)
    common.add_argument("--json", action="store_true", help="Print one JSON object instead of text")
    commands = parser.add_subparsers(dest="inbox_command", required=True)

    propose = commands.add_parser("propose", parents=[common], help="Put a line forward for the page")
    propose.add_argument("text")
    propose.add_argument("--section", default=None, help="Heading to put the line under")
    propose.add_argument("--by", required=True, help="Who proposes it")
    propose.set_defaults(inbox_handler=_cmd_propose)

    for name, help_text in (("approve", "Let one line onto the page"), ("remove", "Take one line off the page")):
        decide = commands.add_parser(name, parents=[common], help=help_text)
        decide.add_argument("line", metavar="LINE", help="Id of a line, or its first characters")
        decide.add_argument("--by", required=True, help="Who decided")
        decide.set_defaults(inbox_handler=_cmd_decide)

    listing = commands.add_parser("list", parents=[common], help="The lines and what was decided about them")
    listing.add_argument("--status", choices=(*LINE_STATUSES, "all"), default="all")
    listing.set_defaults(inbox_handler=_cmd_list)

    preview = commands.add_parser("preview", parents=[common], help="The page exactly as it would be published")
    preview.add_argument("--title", default=DEFAULT_TITLE)
    preview.set_defaults(inbox_handler=_cmd_preview)


def main(argv: Sequence[str] | None = None) -> int:
    """The profile commands as a program of their own."""
    return run_module("max_chronicle.chat_profile", "The page a chat assistant may read, approved line by line.",
                      _configure, argv)


if __name__ == "__main__":
    raise SystemExit(main())
