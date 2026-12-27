"""The Google bridge against a fake Tasks and Drive server on loopback; nothing here reaches Google."""

from __future__ import annotations

from collections.abc import Iterator
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import re
import threading
from urllib.parse import parse_qs, unquote, urlsplit

import pytest

from max_chronicle.chat_google import (
    DOC_ID,
    GoogleApi,
    GoogleError,
    marked_text,
    publish_profile,
    pull_tasks,
)
from max_chronicle.chat_inbox import ChatInbox, InboxError, inbox_path
from max_chronicle.chat_profile import ChatProfile, main as profile_main

TOKEN = "fake-access"
PAGE = 2  # tasks per page of the fake, whatever is asked for, so that lists span pages


class FakeGoogle:
    """The parts of Tasks v1 and Drive v3 the bridge uses, as their discovery documents describe them."""

    def __init__(self) -> None:
        self.lists: dict[str, list[dict]] = {"inbox": [], "home": []}
        self.files: dict[str, dict] = {}
        self.requests: list[tuple[str, str]] = []
        self.fail: dict[tuple[str, str], int] = {}  # (method, part of the path) -> HTTP status

    def task(self, title: str, *, notes: str | None = None, task_list: str = "inbox", **given) -> dict:
        number = sum(map(len, self.lists.values())) + 1
        task = {"id": f"task/{number}", "title": title, "status": "needsAction",
                "updated": f"2026-05-0{number}T10:00:00.000Z", **({"notes": notes} if notes else {}), **given}
        self.lists[task_list].append(task)
        return task

    def answer(self, method: str, path: str, query: dict[str, str], body: bytes, content_type: str) -> tuple[int, dict]:
        self.requests.append((method, path))
        for (failing, part), status in self.fail.items():
            if failing == method and part in path:
                return status, {"error": {"message": "made to fail"}}
        if path == "/tasks/v1/users/@me/lists":
            return 200, {"items": [{"id": name} for name in self.lists]}
        if tasks := re.fullmatch(r"/tasks/v1/lists/([^/]+)/tasks(?:/([^/]+))?", path):
            rows = self.lists[unquote(tasks[1])]
            if method == "PATCH":
                (row,) = [row for row in rows if row["id"] == unquote(tasks[2])]
                row.update(json.loads(body))
                return 200, row
            rows = [row for row in rows if query["showCompleted"] == "true" or row["status"] != "completed"]
            start = int(query.get("pageToken", 0))
            more = {"nextPageToken": str(start + PAGE)} if start + PAGE < len(rows) else {}
            return 200, {"items": rows[start:start + PAGE], **more}
        if path == "/upload/drive/v3/files" and method == "POST":
            boundary = content_type.split("boundary=")[1]
            _, metadata, media, _ = body.decode().split(f"--{boundary}")
            file_id = f"doc-{len(self.files) + 1}"
            self.files[file_id] = {**json.loads(metadata.split("\r\n\r\n", 1)[1]), "trashed": False,
                                   "text": media.split("\r\n\r\n", 1)[1].removesuffix("\r\n")}
            return 200, {"id": file_id}
        if path == "/drive/v3/files":
            assert "appProperties has { key='chronicleProfile' and value='1' }" in query["q"]
            return 200, {"files": [{"id": key} for key, file in self.files.items() if not file["trashed"]]}
        file_id = path.rsplit("/", 1)[1]
        if file_id not in self.files:
            return 404, {"error": {"message": "File not found"}}
        if method == "PATCH":
            assert (query["uploadType"], content_type) == ("media", "text/plain; charset=UTF-8")
            self.files[file_id]["text"] = body.decode()
        return 200, {"id": file_id, "trashed": self.files[file_id]["trashed"]}


@pytest.fixture()
def google() -> Iterator[FakeGoogle]:
    fake = FakeGoogle()

    class Handler(BaseHTTPRequestHandler):
        def handle_any(self) -> None:
            parts = urlsplit(self.path)
            body = self.rfile.read(int(self.headers.get("Content-Length") or 0))
            if self.headers.get("Authorization") != f"Bearer {TOKEN}":
                status, answer = 401, {"error": {"message": "no token"}}
            else:
                query = {key: values[0] for key, values in parse_qs(parts.query).items()}
                status, answer = fake.answer(self.command, parts.path, query, body,
                                             self.headers.get("Content-Type") or "")
            encoded = json.dumps(answer).encode()
            self.send_response(status)
            if status == 302:
                self.send_header("Location", "http://127.0.0.1:9/elsewhere")
            self.send_header("Content-Length", str(len(encoded)))
            self.end_headers()
            self.wfile.write(encoded)

        do_GET = do_POST = do_PATCH = handle_any

        def log_message(self, *args) -> None:
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True).start()
    fake.url = f"http://127.0.0.1:{server.server_port}"
    yield fake
    server.shutdown()
    server.server_close()


@pytest.fixture()
def api(google) -> GoogleApi:
    return GoogleApi(lambda: TOKEN, tasks_url=google.url, drive_url=google.url)


@pytest.fixture()
def inbox(loaded_manifest) -> ChatInbox:
    return ChatInbox(inbox_path(loaded_manifest))


@pytest.fixture()
def profile(inbox) -> ChatProfile:
    return ChatProfile(inbox)


def _approve(profile: ChatProfile, text: str, **given) -> dict:
    return profile.approve(profile.propose(text, by="agent", **given)["id"], by="operator")


@pytest.mark.parametrize("task, text", [
    ({"title": "#mem test"}, "test"),
    ({"title": "#MEM: test"}, "test"),
    ({"title": "Remember the test #mem"}, "Remember the test"),
    ({"title": "The car", "notes": "#mem a hatchback"}, "The car\na hatchback"),
    # As an assistant really filed one: the marker last, and a note that names the rule.
    ({"title": "Started on the garden #mem", "notes": "Filed under the #mem rule (2026-05-01)."},
     "Started on the garden\nFiled under the #mem rule (2026-05-01)."),
    ({"title": "Remember the test: #mem.", "notes": "#mem"}, "Remember the test:"),
    ({"title": "#mem"}, ""),
    ({"title": " #mem #mem "}, ""),
    ({"title": "Buy bread"}, None),
    ({"title": "#memory card"}, None),
    ({}, None),
])
def test_the_marker_is_a_word_of_its_own_anywhere_in_the_task(task, text):
    assert marked_text(task) == text


def test_marked_tasks_go_to_the_quarantine_and_are_completed(google, api, inbox):
    marked = [google.task(f"#mem thought {number}") for number in range(5)]  # three pages of the fake
    marked.append(google.task("#mem from another list", notes="with details", task_list="home"))
    others = [google.task("Buy bread"), google.task("#mem done before", status="completed"), google.task("#mem")]
    report = pull_tasks(api, inbox)
    assert report == {"stored": 6, "repeats": 0, "completed": 6, "empty": 1, "failed": []}
    assert {task["status"] for task in marked} == {"completed"}
    assert [task["status"] for task in others] == ["needsAction", "completed", "needsAction"]
    items = inbox.items()
    assert [item["raw_text"] for item in items][-1] == "from another list\nwith details"
    assert items[0]["sightings"] == [{
        "source": "google-tasks", "client": "gemini-app", "external_id": "task/1",
        "captured_at_utc": "2026-05-01T10:00:00Z", "received_at_utc": items[0]["created_at_utc"]}]
    assert pull_tasks(api, inbox)["stored"] == 0


def test_a_task_that_could_not_be_completed_is_completed_by_the_next_pull(google, api, inbox):
    task = google.task("#mem thought")
    google.fail["PATCH", "/tasks/v1/"] = 503
    report = pull_tasks(api, inbox)
    assert (report["stored"], report["completed"]) == (1, 0)
    assert "HTTP 503" in report["failed"][0]["error"]
    google.fail.clear()
    report = pull_tasks(api, inbox)
    assert (report["stored"], report["repeats"], report["completed"]) == (0, 1, 1)
    assert task["status"] == "completed"
    assert len(inbox.items()[0]["sightings"]) == 1


def test_a_task_that_cannot_be_stored_stays_open_and_stops_no_other(google, api, inbox):
    long, short = google.task("#mem long", notes="x" * 30_000), google.task("#mem short")
    report = pull_tasks(api, inbox)
    assert (report["stored"], report["completed"], len(report["failed"])) == (1, 1, 1)
    assert (long["status"], short["status"]) == ("needsAction", "completed")


def test_a_failed_listing_completes_nothing(google, api, inbox):
    task = google.task("#mem thought")
    google.fail["GET", "/lists/home/"] = 500
    with pytest.raises(GoogleError) as caught:
        pull_tasks(api, inbox)
    assert caught.value.status == 500
    assert task["status"] == "needsAction" and inbox.items(None) == []


def test_only_approved_lines_are_published(google, api, profile):
    profile.propose("Has a dog", by="agent")
    assert publish_profile(api, profile) == {"result": "nothing_approved", "document_id": None}
    assert google.requests == []

    _approve(profile, "Drives a hatchback", section="Car")
    _approve(profile, "Speaks two languages")
    assert publish_profile(api, profile, title="Обо мне") == {"result": "created", "document_id": "doc-1"}
    document = google.files["doc-1"]
    assert (document["name"], document["mimeType"]) == ("Обо мне", "application/vnd.google-apps.document")
    day = profile.lines("approved")[0]["decided_at_utc"][:10]
    assert document["text"] == f"Обо мне\n{day}\n\n- Speaks two languages\n\nCar\n- Drives a hatchback\n"
    assert publish_profile(api, profile, title="Обо мне")["result"] == "unchanged"


def test_a_line_taken_back_leaves_the_document_even_when_it_was_the_last(google, api, profile):
    line = _approve(profile, "Drives a hatchback")
    publish_profile(api, profile)
    profile.remove(line["id"][:8], by="operator")
    assert publish_profile(api, profile)["result"] == "updated"
    assert "hatchback" not in google.files["doc-1"]["text"]
    assert len(google.files) == 1


def test_a_lost_document_id_finds_the_document_again(google, api, profile):
    _approve(profile, "Drives a hatchback")
    publish_profile(api, profile)
    with profile.inbox.transaction() as connection:
        connection.execute("DELETE FROM bridge_state")
    assert publish_profile(api, profile) == {"result": "updated", "document_id": "doc-1"}
    assert len(google.files) == 1


def test_a_document_in_the_trash_or_deleted_stops_publishing(google, api, profile):
    _approve(profile, "Drives a hatchback")
    publish_profile(api, profile)
    _approve(profile, "Has a dog")
    google.files["doc-1"]["trashed"] = True
    with pytest.raises(GoogleError, match="in the trash"):
        publish_profile(api, profile)
    del google.files["doc-1"]
    with pytest.raises(GoogleError, match="HTTP 404"):
        publish_profile(api, profile)
    assert google.files == {} and profile.state(DOC_ID) == "doc-1"


def test_a_failed_update_is_tried_again(google, api, profile):
    _approve(profile, "Drives a hatchback")
    publish_profile(api, profile)
    _approve(profile, "Has a dog")
    google.fail["PATCH", "/upload/"] = 500
    with pytest.raises(GoogleError):
        publish_profile(api, profile)
    google.fail.clear()
    assert publish_profile(api, profile)["result"] == "updated"
    assert "Has a dog" in google.files["doc-1"]["text"]


def test_the_token_goes_to_no_other_address(google, api):
    google.fail["GET", "/users/@me/lists"] = 302
    with pytest.raises(GoogleError, match="HTTP 302"):
        list(api.pages(f"{google.url}/tasks/v1/users/@me/lists", {}))
    with pytest.raises(ValueError, match="refusing to send an access token over http"):
        GoogleApi(lambda: TOKEN, tasks_url="http://tasks.example.com")


def test_a_wrong_token_is_an_error_not_an_empty_list(google, inbox):
    google.task("#mem thought")
    with pytest.raises(GoogleError) as caught:
        pull_tasks(GoogleApi(lambda: "stale", tasks_url=google.url, drive_url=google.url), inbox)
    assert caught.value.status == 401


def test_a_line_is_approved_as_the_exact_text_that_is_published(profile):
    line = profile.propose("  Has   a dog ", by="agent")
    assert (line["text"], line["status"]) == ("Has a dog", "proposed")
    assert profile.approve(line["id"], by="operator")["decided_by"] == "operator"
    assert profile.propose("Has a dog", by="agent")["status"] == "approved"  # nothing to approve twice
    profile.remove(line["id"], by="operator")
    with pytest.raises(InboxError, match="propose it again"):
        profile.approve(line["id"], by="operator")
    assert profile.propose("Has a dog", by="agent")["status"] == "proposed"
    for text, message in (("x" * 501, "1 to 500"), ("password = hunter2hunter2hunter2", "secret"),
                          ("Has a\u200b dog", "invisible")):
        with pytest.raises(InboxError, match=message):
            profile.propose(text, by="agent")


def test_the_profile_commands_show_the_page_before_it_is_published(chronicle_sandbox, capsys):
    def run(*arguments: str) -> str:
        assert profile_main(["--manifest", str(chronicle_sandbox.manifest_path), *arguments]) == 0
        return capsys.readouterr().out

    assert run("preview") == "About me\n"
    line = json.loads(run("propose", "Has a dog", "--by", "agent", "--json"))["line"]
    assert "Has a dog" not in run("preview")
    run("approve", line["id"][:8], "--by", "operator")
    assert "- Has a dog" in run("preview")
    run("remove", line["id"][:8], "--by", "operator")
    assert "Has a dog" not in run("preview")
    assert "removed" in run("list")
