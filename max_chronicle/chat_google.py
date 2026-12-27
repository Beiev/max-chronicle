"""The Google side of the chat bridge: tasks in, one document out.

A chat assistant that can write to Google Tasks and read Google Docs, and nothing
of ours, talks to Chronicle through both:

- ``pull_tasks`` takes the open tasks marked ``#mem`` into the quarantine
  (``chat_inbox``) and completes each one after it is stored. A failure between
  the two steps only means that the next pull completes it.
- ``publish_profile`` writes the approved lines (``chat_profile``) to one Google
  Doc that this app created, replacing its whole content.

Nothing here signs in: the caller passes a function that returns an access token
for the two scopes below. No command and no schedule runs this module yet.

API facts, read 2026-12-27: Tasks v1 and Drive v3 discovery documents; a media
upload to an existing Google Doc replaces its full contents
(developers.google.com/workspace/drive/api/guides/manage-uploads).
"""

from __future__ import annotations

from collections.abc import Callable, Iterator
import json
import re
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urlencode, urlsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener
import uuid

from .chat_inbox import ChatInbox, InboxError, content_hash
from .chat_profile import APPROVED, DEFAULT_TITLE, ChatProfile

# The narrowest that work: every task list, and only the Drive files this app made.
SCOPES = ("https://www.googleapis.com/auth/tasks", "https://www.googleapis.com/auth/drive.file")

TASKS_URL = "https://tasks.googleapis.com"
DRIVE_URL = "https://www.googleapis.com"
TASKS_PAGE = 100  # the most tasks.list returns at once
TIMEOUT_S = 30
ERROR_BODY_CHARS = 300
LOOPBACK = frozenset({"127.0.0.1", "::1", "localhost"})

DEFAULT_MARKER = "#mem"
TASKS_SOURCE = "google-tasks"
DEFAULT_CLIENT = "gemini-app"

DOC_TYPE = "application/vnd.google-apps.document"
PAGE_TYPE = "text/plain; charset=UTF-8"
APP_PROPERTY = "chronicleProfile"  # private to this app; finds the document when its id was lost
DOC_ID, DOC_HASH = "profile_doc_id", "profile_doc_hash"


class GoogleError(RuntimeError):
    """A Google API call that failed; ``status`` is the HTTP status, or None when none came back."""

    def __init__(self, message: str, status: int | None = None) -> None:
        super().__init__(message)
        self.status = status


class _NoRedirect(HTTPRedirectHandler):
    """A redirect would carry the access token to another address."""

    def redirect_request(self, *args: Any, **kwargs: Any) -> None:
        return None


class GoogleApi:
    """JSON calls to the Tasks and Drive APIs with a bearer token."""

    def __init__(self, access_token: Callable[[], str], *, tasks_url: str = TASKS_URL,
                 drive_url: str = DRIVE_URL) -> None:
        for url in (tasks_url, drive_url):
            parts = urlsplit(url)
            if parts.scheme != "https" and parts.hostname not in LOOPBACK:
                raise ValueError(f"refusing to send an access token over {parts.scheme or 'no scheme'}: {url}")
        self._access_token = access_token
        self._opener = build_opener(_NoRedirect)
        self.tasks_url, self.drive_url = tasks_url.rstrip("/"), drive_url.rstrip("/")

    def call(self, method: str, url: str, *, query: dict[str, Any] | None = None, body: bytes | None = None,
             content_type: str = "application/json; charset=UTF-8") -> dict[str, Any]:
        """One request; the decoded JSON answer, or a GoogleError. The caller's next run is the retry."""
        headers = {"Authorization": f"Bearer {self._access_token()}", "Accept": "application/json"}
        if body is not None:
            headers["Content-Type"] = content_type
        target = f"{url}?{urlencode(query)}" if query else url
        where = f"{method} {urlsplit(url).path}"
        try:
            with self._opener.open(Request(target, data=body, headers=headers, method=method),
                                   timeout=TIMEOUT_S) as answer:
                decoded = json.loads(answer.read() or b"{}")
        except HTTPError as exc:
            with exc:
                detail = exc.read(ERROR_BODY_CHARS).decode("utf-8", "replace")
            raise GoogleError(f"{where}: HTTP {exc.code} {detail}", exc.code) from exc
        except (URLError, OSError) as exc:
            raise GoogleError(f"{where}: {exc}") from exc
        except ValueError as exc:
            raise GoogleError(f"{where}: the answer is not JSON") from exc
        if not isinstance(decoded, dict):
            raise GoogleError(f"{where}: the answer is not a JSON object")
        return decoded

    def pages(self, url: str, query: dict[str, Any]) -> Iterator[dict[str, Any]]:
        """The items of every page of a list."""
        token: str | None = None
        while True:
            page = self.call("GET", url, query={**query, **({"pageToken": token} if token else {})})
            yield from page.get("items") or []
            token = page.get("nextPageToken")
            if not token:
                return


def marked_text(task: dict[str, Any], marker: str = DEFAULT_MARKER) -> str | None:
    """A task's title and notes without the marker; None when it does not carry the marker.

    The marker counts anywhere in either, in any letter case, as a word of its
    own: an assistant that rephrases a request may move it. It is taken off the
    ends of a part only; inside a sentence it is part of what was written.
    """
    word = rf"(?<!\w){re.escape(marker)}(?!\w)"
    parts = [str(task.get("title") or ""), str(task.get("notes") or "")]
    if not any(re.search(word, part, re.IGNORECASE) for part in parts):
        return None
    ends = re.compile(rf"\A\s*(?:{word}[:,.]?\s*)+|(?:{word}[:,.]?\s*)+\Z", re.IGNORECASE)
    return "\n".join(part for part in (ends.sub("", part).strip() for part in parts) if part)


def pull_tasks(api: GoogleApi, inbox: ChatInbox, *, marker: str = DEFAULT_MARKER,
               client: str = DEFAULT_CLIENT) -> dict[str, Any]:
    """Take every open task with *marker* into the quarantine, then complete it.

    Returns:
        ``stored``, ``repeats`` and ``completed`` counts, ``empty`` (marked tasks
        without a text, left open) and ``failed`` with a reason per task. A task
        that failed stays open and is tried again by the next pull.
    """
    lists = f"{api.tasks_url}/tasks/v1/users/@me/lists"
    # Everything is read before anything is completed: completing a task while
    # reading would move the ones behind it across a page border.
    found = [(task_list["id"], task, text)
             for task_list in api.pages(lists, {})
             for task in api.pages(f"{api.tasks_url}/tasks/v1/lists/{quote(task_list['id'], safe='')}/tasks",
                                   {"maxResults": TASKS_PAGE, "showCompleted": "false"})
             if (text := marked_text(task, marker)) is not None]
    report: dict[str, Any] = {"stored": 0, "repeats": 0, "completed": 0, "empty": 0, "failed": []}
    for list_id, task, text in found:
        if not text:
            report["empty"] += 1
            continue
        try:
            # A task has no creation time; `updated` is the closest the API tells.
            added = inbox.add(text, source=TASKS_SOURCE, client=client, external_id=task["id"],
                              captured_at=task.get("updated"))
            report["stored" if added["result"] == "stored" else "repeats"] += 1
            api.call("PATCH", f"{api.tasks_url}/tasks/v1/lists/{quote(list_id, safe='')}/tasks/"
                              f"{quote(task['id'], safe='')}", body=b'{"status": "completed"}')
            report["completed"] += 1
        except (GoogleError, InboxError) as exc:
            report["failed"].append({"task": task["id"], "error": str(exc)})
    return report


def publish_profile(api: GoogleApi, profile: ChatProfile, *, title: str = DEFAULT_TITLE) -> dict[str, Any]:
    """Make the Google Doc say what the approved lines say.

    The document is created once and then replaced as a whole, so an edit made in
    it by hand is lost at the next change. When it is gone or in the trash,
    publishing stops with an error: deleting it is a way to say no.

    Returns:
        ``result`` (``nothing_approved``, ``unchanged``, ``created`` or
        ``updated``) and ``document_id``.
    """
    page = profile.render(title)
    digest, document = content_hash(page), profile.state(DOC_ID)
    if document is None and not profile.lines(APPROVED):
        return {"result": "nothing_approved", "document_id": None}
    if document is not None and profile.state(DOC_HASH) == digest:
        return {"result": "unchanged", "document_id": document}
    files = f"{api.drive_url}/drive/v3/files"
    if document is None:
        # A document made by a run that died before it could remember the id.
        mine = api.call("GET", files, query={
            "q": f"appProperties has {{ key='{APP_PROPERTY}' and value='1' }} and trashed = false",
            "fields": "files(id)", "spaces": "drive"}).get("files") or []
        document = mine[0]["id"] if mine else None
    if document is None:
        document, result = _create(api, title, page), "created"
    else:
        path = quote(document, safe="")
        if api.call("GET", f"{files}/{path}", query={"fields": "id,trashed"}).get("trashed"):
            raise GoogleError(f"the profile document {document} is in the trash; restore it to publish again")
        api.call("PATCH", f"{api.drive_url}/upload/drive/v3/files/{path}",
                 query={"uploadType": "media", "fields": "id"}, body=page.encode("utf-8"), content_type=PAGE_TYPE)
        result = "updated"
    profile.remember(**{DOC_ID: document, DOC_HASH: digest})
    return {"result": result, "document_id": document}


def _create(api: GoogleApi, title: str, page: str) -> str:
    """A new Google Doc with the page in it, marked as this app's own; its id."""
    metadata = json.dumps({"name": title, "mimeType": DOC_TYPE, "appProperties": {APP_PROPERTY: "1"}},
                          ensure_ascii=False)
    boundary = f"chronicle-{uuid.uuid4().hex}"
    body = (f"--{boundary}\r\nContent-Type: application/json; charset=UTF-8\r\n\r\n{metadata}\r\n"
            f"--{boundary}\r\nContent-Type: {PAGE_TYPE}\r\n\r\n{page}\r\n--{boundary}--\r\n")
    created = api.call("POST", f"{api.drive_url}/upload/drive/v3/files",
                       query={"uploadType": "multipart", "fields": "id"}, body=body.encode("utf-8"),
                       content_type=f"multipart/related; boundary={boundary}")
    if not created.get("id"):
        raise GoogleError("Drive created a document without telling its id")
    return str(created["id"])
