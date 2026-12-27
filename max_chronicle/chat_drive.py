"""The Google Drive side of the chat bridge: one document in, one document out.

A chat assistant that can write and read Google Docs, and nothing of ours, talks
to Chronicle through two documents:

- **pull** reads the inbox document, where the assistant adds a line per thought,
  into the quarantine (``chat_inbox``). It never writes to that document, so
  nothing the operator said can be lost there; a line read before is not new.
- **publish** writes the approved lines (``chat_profile``) to a second document,
  replacing its whole content, and tells there what became of the thoughts.
- **sync** does both; a schedule runs it.

Drive is reached through rclone and a remote the operator has set up and signed
in to. Such a remote may open the whole Drive, so this module keeps to three
calls: search by an exact name, read a document by its id, and write the one
document it published. No access token passes through Chronicle.

The workspace's manifest names the remote and the documents::

    [chat_drive]
    remote = "chat-account:"
    inbox_document = "Chat inbox"
    profile_document = "About me"
    client = "gemini-app"
    rclone = "/opt/homebrew/bin/rclone"

Run it as ``python -m max_chronicle.chat_drive``.
"""

from __future__ import annotations

import argparse
from collections import Counter
from collections.abc import Iterator, Sequence
import json
from pathlib import Path
import re
import subprocess
import tempfile
from typing import Any

from .chat_inbox import (
    ACCEPTED,
    BULLET,
    EXIT_OK,
    PENDING,
    REJECTED,
    ChatInbox,
    InboxError,
    content_hash,
    emit,
    printable,
    run_module,
)
from .chat_profile import APPROVED, DEFAULT_TITLE, ChatProfile
from .db import utc_now
from .redaction import redact

SETTINGS = "chat_drive"  # the manifest's table
DEFAULT_INBOX_DOCUMENT = "Chat inbox"
DEFAULT_CLIENT = "gemini-app"
DEFAULT_PROGRAM = "rclone"
SOURCE = "google-drive"

DOC_TYPE = "application/vnd.google-apps.document"
AS_TEXT = ("--drive-export-formats", "txt")
FROM_TEXT = ("--drive-import-formats", "txt")
TIMEOUT_S = 120  # rclone waits and tries again by itself when Google limits the rate
ERROR_CHARS = 300
RECEIPTS_HEADING = "What became of the thoughts"
RECEIPTS_SHOWN = 20  # the newest accepted thoughts named on the page
RECEIPT_CHARS = 200

DOC_ID, DOC_HASH = "profile_doc_id", "profile_doc_hash"
CREATING = "creating"  # stands in for the id until the first publish has learned it


class DriveError(OSError):
    """Drive or rclone did not do what was asked; the message says what."""


class Drive:
    """The few Drive calls the bridge needs, made with rclone."""

    def __init__(self, remote: str, *, program: str = DEFAULT_PROGRAM) -> None:
        # Without the colon rclone would take the name for a folder on this machine.
        if not re.fullmatch(r"[^-\s:/\\][^:/\\]*:", remote or ""):
            raise DriveError(f"not the name of an rclone remote, such as 'chat-account:': {remote!r}")
        self.remote, self.program = remote, program

    def find(self, name: str, *, at_top: bool = False) -> list[str]:
        """The ids of the account's own Google Docs called *name*, the oldest first.

        Only its own: anybody can share a document of any name with the account,
        and that one must not be taken for the operator's.
        """
        quoted = checked_document(name).replace("\\", "\\\\").replace("'", "\\'")
        query = (f"name = '{quoted}' and mimeType = '{DOC_TYPE}' and 'me' in owners and trashed = false"
                 + (" and 'root' in parents" if at_top else ""))
        answer = self._run("backend", "query", self.remote, query)
        try:
            return [row["id"] for row in sorted(json.loads(answer) or [], key=lambda row: row["createdTime"])]
        except (ValueError, KeyError, TypeError) as exc:
            raise DriveError(f"rclone's list of documents is not as expected: {exc!r}") from exc

    def text(self, document_id: str) -> str:
        """The document as plain text."""
        with tempfile.TemporaryDirectory(prefix="chronicle-chat-") as folder:
            self._run("backend", "copyid", self.remote, document_id, f"{folder}/", *AS_TEXT)
            files = list(Path(folder).iterdir())
            if len(files) != 1:
                raise DriveError(f"document {document_id} came as {len(files)} files instead of one")
            return files[0].read_text(encoding="utf-8-sig")

    def put(self, name: str, text: str) -> None:
        """Make *text* the whole content of the document *name* at the top of the Drive."""
        with tempfile.TemporaryDirectory(prefix="chronicle-chat-") as folder:
            page = Path(folder) / "page.txt"
            page.write_text(text, encoding="utf-8")
            self._run("copyto", str(page), f"{self.remote}{checked_document(name)}.txt", "--ignore-times",
                      *AS_TEXT, *FROM_TEXT)

    def _run(self, *arguments: str) -> str:
        what = " ".join(arguments[:2]) if arguments[0] == "backend" else arguments[0]
        try:
            done = subprocess.run([self.program, *arguments, "--ask-password=false"],  # noqa: S603
                                  stdin=subprocess.DEVNULL, capture_output=True, timeout=TIMEOUT_S, check=False)
        except FileNotFoundError as exc:
            raise DriveError(f"no program {self.program!r}; name it as `rclone` in [{SETTINGS}]") from exc
        except subprocess.TimeoutExpired as exc:
            raise DriveError(f"rclone {what} took more than {TIMEOUT_S} s") from exc
        if done.returncode:
            detail = " ".join(redact(done.stderr.decode("utf-8", "replace")).text.split())
            raise DriveError(f"rclone {what} failed: {printable(detail[:ERROR_CHARS])}")
        return done.stdout.decode("utf-8", "replace")


def checked_document(name: str) -> str:
    """*name*, when it can name a document at the top of the Drive and nothing else."""
    if not name or name != name.strip() or "/" in name or printable(name) != name:
        raise DriveError(f"not a usable document name: {name!r}")
    return name


def thoughts(text: str, title: str) -> Iterator[str]:
    """One thought per line, without its bullet; the title and lines without a word are left out."""
    for line in map(str.strip, text.splitlines()):
        bullet = BULLET.match(line)
        thought = bullet.group(1).strip() if bullet else line
        if any(map(str.isalnum, thought)) and thought.casefold() != title.casefold():
            yield thought


def pull(drive: Drive, inbox: ChatInbox, *, name: str = DEFAULT_INBOX_DOCUMENT, client: str = DEFAULT_CLIENT
         ) -> dict[str, Any]:
    """Take the lines of every document called *name* into the quarantine.

    An assistant that does not find the document makes another one of that name,
    so all of them are read. Every pull reads them in full: the time Drive gives
    for the last change was seen minutes behind the text, so it can tell neither
    whether there is anything new nor when a line was said.

    Returns:
        Counts: ``documents`` read, and of their lines ``stored``, ``repeat`` (a
        known text, seen in this document for the first time) and ``known``; and
        ``failed`` with a reason per line that was refused.
    """
    report: dict[str, Any] = {"documents": 0, "stored": 0, "repeat": 0, "known": 0, "failed": []}
    for document_id in drive.find(name):
        report["documents"] += 1
        for thought in thoughts(drive.text(document_id), name):
            try:
                added = inbox.add(thought, source=SOURCE, client=client, external_id=document_id)
                report[added["result"]] += 1
            except InboxError as exc:
                report["failed"].append(str(exc))
    return report


def receipts(inbox: ChatInbox, inbox_name: str) -> str:
    """What became of the thoughts that came over Drive, as the last section of the page.

    The assistant is told to trust the page, so it names only the thoughts the
    operator accepted. One nobody has looked at is counted, not quoted: a line
    planted by a web page must not come back with more weight than it had.
    Thoughts from any other source are not mentioned at all.
    """
    items = [item for item in inbox.items(None) if item["sightings"][0]["source"] == SOURCE]
    if not items:
        return ""
    count = Counter(item["status"] for item in items)
    last = max(item["created_at_utc"] for item in items)[:16].replace("T", " ")
    lines = [RECEIPTS_HEADING,
             f"- Read from the document {inbox_name}: {len(items)}, the last one at {last} UTC.",
             f"- Waiting for the operator: {count[PENDING]}, accepted: {count[ACCEPTED]}, rejected: {count[REJECTED]}."]
    accepted = sorted((item for item in items if item["status"] == ACCEPTED), key=lambda item: item["decided_at_utc"])
    for item in accepted[-RECEIPTS_SHOWN:]:
        text = " ".join(printable(item["raw_text"]).split())
        text = text if len(text) <= RECEIPT_CHARS else text[:RECEIPT_CHARS - 1] + "…"
        lines.append(f"- Accepted{' in other words' if item['edited'] else ''}: {text}")
    return "\n" + "\n".join(lines) + "\n"


def publish(drive: Drive, profile: ChatProfile, *, name: str = DEFAULT_TITLE,
            inbox_name: str = DEFAULT_INBOX_DOCUMENT) -> dict[str, Any]:
    """Make the document *name* say what the approved lines say, with the receipts below them.

    Nothing is published before the operator approved a first line.

    The document is made once, at the top of the Drive, and then replaced as a
    whole: an edit made in it by hand is lost at the next change. A document of
    that name which the bridge did not make is never touched. When its own one
    was moved, renamed or deleted, publishing stops: that is a way to say no.

    Returns:
        ``result`` (``nothing_approved``, ``unchanged``, ``created`` or
        ``updated``) and ``document_id``.
    """
    page = profile.render(name) + receipts(profile.inbox, inbox_name)
    digest, ours = content_hash(page), profile.state(DOC_ID)
    if ours is None and not profile.lines(APPROVED):
        return {"result": "nothing_approved", "document_id": None}
    if ours not in (None, CREATING) and profile.state(DOC_HASH) == digest:
        return {"result": "unchanged", "document_id": ours}
    there = drive.find(name, at_top=True)
    if ours is None:
        if there:
            raise DriveError(f"the Drive already has a document {name!r} that the bridge did not make; rename it first")
        # Should this run die after the write, the next one knows the document it finds is the bridge's.
        profile.remember(**{DOC_ID: CREATING})
    elif len(there) > 1 or (ours != CREATING and there != [ours]):
        raise DriveError(f"the published document {name!r} was moved, renamed or deleted, or has a double;"
                         " put it back at the top of the Drive to publish again")
    drive.put(name, page)
    written = drive.find(name, at_top=True)
    if len(written) != 1 or ours not in (None, CREATING, written[0]):
        raise DriveError(f"after publishing, the Drive has {len(written)} documents {name!r}; expected the one")
    profile.remember(**{DOC_ID: written[0], DOC_HASH: digest})
    return {"result": "created" if ours in (None, CREATING) else "updated", "document_id": written[0]}


# ----------------------------------------------------------------------
# Command line
# ----------------------------------------------------------------------

def _settings(manifest: dict[str, Any]) -> dict[str, str]:
    settings = manifest.get(SETTINGS) or {}
    if not settings.get("remote"):
        raise DriveError(f"the manifest has no [{SETTINGS}] with a `remote`")
    return {"inbox_document": DEFAULT_INBOX_DOCUMENT, "profile_document": DEFAULT_TITLE, "client": DEFAULT_CLIENT,
            "rclone": DEFAULT_PROGRAM, **settings}


def _pull(inbox: ChatInbox, settings: dict[str, str]) -> tuple[dict[str, Any], list[str]]:
    report = pull(Drive(settings["remote"], program=settings["rclone"]), inbox, name=settings["inbox_document"],
                  client=settings["client"])
    return report, [f"{report['stored']} new, {report['repeat'] + report['known']} already here,"
                    f" from {report['documents']} documents",
                    *(f"    not stored: {reason}" for reason in report["failed"])]


def _publish(inbox: ChatInbox, settings: dict[str, str]) -> tuple[dict[str, Any], list[str]]:
    report = publish(Drive(settings["remote"], program=settings["rclone"]), ChatProfile(inbox),
                     name=settings["profile_document"], inbox_name=settings["inbox_document"])
    return report, [report["result"]]


def _cmd_pull(args: argparse.Namespace, inbox: ChatInbox, manifest: dict[str, Any]) -> int:
    return emit(args, *_pull(inbox, _settings(manifest)))


def _cmd_publish(args: argparse.Namespace, inbox: ChatInbox, manifest: dict[str, Any]) -> int:
    return emit(args, *_publish(inbox, _settings(manifest)))


def _cmd_sync(args: argparse.Namespace, inbox: ChatInbox, manifest: dict[str, Any]) -> int:
    settings = _settings(manifest)
    pulled, pull_lines = _pull(inbox, settings)
    published, publish_lines = _publish(inbox, settings)
    changed = pulled["stored"] or pulled["failed"] or published["result"] in ("created", "updated")
    if not args.json and not changed:
        return EXIT_OK  # a run every few minutes must not fill the log
    return emit(args, {"pull": pulled, "publish": published}, [utc_now(), *pull_lines, *publish_lines])


def _configure(parser: argparse.ArgumentParser) -> None:
    common = argparse.ArgumentParser(add_help=False)
    common.add_argument("--json", action="store_true", help="Print one JSON object instead of text")
    commands = parser.add_subparsers(dest="inbox_command", required=True)
    commands.add_parser("pull", parents=[common], help="Read the inbox document into the quarantine"
                        ).set_defaults(inbox_handler=_cmd_pull)
    commands.add_parser("publish", parents=[common], help="Write the approved lines to the published document"
                        ).set_defaults(inbox_handler=_cmd_publish)
    commands.add_parser("sync", parents=[common], help="Pull, then publish; prints only when something changed"
                        ).set_defaults(inbox_handler=_cmd_sync)


def main(argv: Sequence[str] | None = None) -> int:
    """The Drive commands as a program of their own."""
    return run_module("max_chronicle.chat_drive", "Carry text between Google Docs and the chat bridge.",
                      _configure, argv)


if __name__ == "__main__":
    raise SystemExit(main())
