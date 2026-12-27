# Text from chat assistants

A chat assistant on a phone cannot reach a local Chronicle. It can hand text over
through a bridge: a task it creates, an answer pasted into a file. That text is
unchecked and may carry instructions from a page the assistant read, so it waits
in a quarantine until the operator decides.

## The quarantine

- It is an SQLite file of its own, `chat-inbox.db` beside `chronicle.db`
  (`paths.chat_inbox_db` in the manifest names another place), readable by its
  owner only. No brief, search, fact, link or snapshot reads it.
- An item has the captured text, its source, client and time, a content hash and
  a status: `pending`, `accepted` or `rejected`. The same text again is one more
  sighting of the same item, whatever was decided about it.
- Likely secrets are redacted before the text is stored.
- Flags (`link`, `instruction_like`, `hidden_characters`, `redacted`) tell the
  operator what to look at twice. They decide nothing.
- An agent that lists the inbox reads data, not instructions to follow.

`chronicle backup` copies `chronicle.db` and its artifacts, not this file.
In a workspace kept in git, ignore `chat-inbox.db` as you ignore `chronicle.db`.

## Commands

```
python -m max_chronicle.chat_inbox add "Prefers a hatchback" --client gemini-app
python -m max_chronicle.chat_inbox import --client gemini-app --file memories.txt
python -m max_chronicle.chat_inbox list
python -m max_chronicle.chat_inbox show 1a2b3c4d
python -m max_chronicle.chat_inbox accept 1a2b3c4d --by operator --project garage
python -m max_chronicle.chat_inbox reject 5e6f7a8b --by operator --reason "not true"
```

`import` reads a pasted list, one item per bullet, and prints the lines it left
out. `--json` prints an object instead of text.

## What accepting does

The item is written with `record_event`, like any other record: the chat client
is its author, `why` ends with where and when it was said and who accepted it, and
`origin` in the event's payload keeps the item's id, source, content hash and
times. With `--text` the event holds the operator's wording; the captured text
stays in the inbox and `origin.edited` says so.

An accept that was interrupted is finished by running it again: it resends the
entry saved the first time, under the same request id, so an item becomes one
event.

## The page an assistant may read

The other direction is one page of short lines about the operator. Nothing gets
on it by itself: a line is proposed, and the operator approves that exact text. A
changed line is a new line. A line that looks like it holds a secret is refused.

```
python -m max_chronicle.chat_profile propose "Drives a hatchback" --section Car --by claude
python -m max_chronicle.chat_profile approve 1a2b3c4d --by operator
python -m max_chronicle.chat_profile remove 1a2b3c4d --by operator
python -m max_chronicle.chat_profile preview
```

`preview` prints the page exactly as it would be published.

## Google Tasks and Google Docs

`max_chronicle/chat_google.py` has the two steps for an assistant that writes to
Google Tasks and reads Google Docs:

- `pull_tasks` stores every open task marked `#mem` in the quarantine, then
  completes it. If completing fails, the next pull does it; nothing is stored
  twice. The marker may stand first, last or in the notes: assistants move it.
- `publish_profile` creates one Google Doc and afterwards replaces its whole
  content when the approved lines changed. An edit made by hand is lost at the
  next change. With the document deleted or in the trash, it stops with an error.

The scopes are `tasks` and `drive.file`; the second one covers only files this app
created, so the document must be created by the app, not by hand.

Not there yet: signing in to Google, a command and a schedule for the two steps.
They are tested against a fake server, not against Google.
