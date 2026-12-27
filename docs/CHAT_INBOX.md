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
