# Text from chat assistants

A chat assistant on a phone cannot reach a local Chronicle. It can hand text over
through a bridge: a document it writes to, an answer pasted into a file. That text is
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

## Google Docs

`max_chronicle/chat_drive.py` carries text for an assistant that can write and
read Google Docs:

```
python -m max_chronicle.chat_drive pull
python -m max_chronicle.chat_drive publish
python -m max_chronicle.chat_drive sync      # both, silent when nothing changed
```

- `pull` reads the inbox document, where the assistant adds one line per thought,
  into the quarantine. It never writes to that document, and a line read before
  is not new. All documents of that name which the account owns are read; one that
  somebody else shared is not.
- `publish` makes one document at the top of the Drive and afterwards replaces
  its whole content when the approved lines changed. An edit made in it by hand
  is lost at the next change, so the inbox must be another document. A document
  it did not make is never touched; when its own was moved, renamed or deleted,
  it stops. Nothing is published before a first line is approved.
- The page ends with what became of the thoughts: how many were read, how many
  wait, were accepted or rejected, and the text of the accepted ones. A line that
  still waits is only counted, never quoted: the assistant is told to trust this
  page.

Both go through [rclone](https://rclone.org/drive/) and a remote that the
operator has set up and signed in to; Chronicle sees no access token. The
manifest names it:

```toml
[chat_drive]
remote = "chat-account:"
inbox_document = "Chat inbox"
profile_document = "About me"
client = "gemini-app"
rclone = "/opt/homebrew/bin/rclone"   # when it is not on the PATH of a scheduled run
```

A remote with the `drive` scope opens the whole Drive. What limits the bridge to
its two documents is its code, not Google.

The assistant has to know the two documents. Gemini refused to save an instruction
to write into a document ("When I ask you to remember, add ...") and took a plain
statement, which was enough for "Remember: ..." in a new chat: "My notes that I
ask you to remember are kept in the document Chat inbox on my Google Drive. What
my agents tell is there too, in the document About me." How the two sides work
together is best told on the page itself, as approved lines.

It may say "saved" too early: with the document open beside the chat, the Gemini
app for Mac only drafts the line until the operator accepts it.

Chronicle's own scheduler runs daily jobs only. For `sync` every few minutes use
launchd or cron.
