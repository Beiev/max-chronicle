# Operations

Running Chronicle as a service: the MCP server, the session brief, the web view,
scheduled jobs, backups and schema changes. Recall itself is in [RECALL.md](RECALL.md),
the agent surface in [AGENT_PROTOCOL.md](AGENT_PROTOCOL.md).

## MCP server

Start `chronicle-mcp-chronicler` as a direct child process of the client. A typical
MCP configuration uses an absolute installed command and workspace path:

```json
{
  "mcpServers": {
    "chronicle": {
      "command": "/absolute/path/to/.venv/bin/chronicle-mcp-chronicler",
      "env": {"CHRONICLE_ROOT": "/absolute/path/to/chronicle-workspace"}
    }
  }
}
```

Use your client's equivalent configuration format. Stdio starts with the client
and does not require a separately running HTTP service. For supervised HTTP, use
`chronicle-mcp --transport streamable-http --migrate`; `MCP_HOST`/`MCP_PORT` set its address.
`GET /health` checks service and database availability and names the database,
manifest, schema version and installed code path that answered; `sources_audit` and
startup source health describe freshness. These are different checks.
One HTTP endpoint serves both MCP protocol eras (MCP Python SDK 2). A client
on `2026-07-28` sends each request on its own, with no session, so a server
restart does not interrupt it; an older client gets the `initialize` handshake
and a session, which a restart ends (the client starts a new one) and which
closes after 30 minutes without traffic.
Over HTTP, `/health` also reports the process: event-loop lag (`loop`), the write
queue (`writes`), the last committed write, the background embedder, the MCP
endpoints with their roles (`mcp_endpoints`) and the named background threads
(`threads`).

A server with a writing profile over streamable HTTP serves two MCP endpoints in
one process: `/mcp` with its own profile and `/mcp/read` with the `readonly`
profile (five tools, no `record_event`). They are two server objects; the read
one contributes only its MCP route, `/health`, `/brief` and `/ui` come from the
main one, and the background jobs start once. `/mcp/read` is a read surface
inside a process that can write, unlike a separate `chronicle-mcp-readonly`
process. Once it listens, the server writes its address (`url`, `pid`,
`version`) to `chronicle-server.json` next to the manifest and removes it on a
clean stop.
`GET /health/live` answers from the event loop alone, without the database: a slow
disk makes `/health` degraded (503), only a stuck loop silences `/health/live`.
When the loop stops for 10 s the server writes every thread's stack to its log by
itself, and `SIGUSR1` (advertised as `stack_dump_signal`) does the same on demand,
so a supervisor can record a hang before it restarts the process.

An HTTP server writes events without waiting for their vectors: a background
thread embeds them after the commit and backs off while Ollama is down. A sweep
with nothing to embed does not call Ollama, so the model stays loaded only for
`CHRONICLE_EMBED_KEEP_ALIVE` (default `5m`) after the last real call and Ollama
unloads it then. The model's context is capped at `CHRONICLE_EMBED_NUM_CTX`
(default 8192 tokens), which for `qwen3-embedding` halves its memory and leaves
shorter texts' vectors unchanged.

Chronicle can start Ollama when it finds it down, for example after a reboot:

```toml
[embedder]
start_command = ["open", "-g", "-a", "Ollama"]  # macOS app; or ["ollama", "serve"]
```

With it, a search waits up to 20 s for Ollama to come up and the model to load,
the load getting at least 3 s even when Ollama came up late, and answers on text
alone if it did not. A background sweep or note sync with work waits up to 60 s
for the start. A `startup_bundle` with `capture=true` holds the write slot, so
its recall waits 3 s at most and never starts Ollama. A start that did not bring
Ollama up is not repeated for a minute, and a start command that is still
running is not run again. Without the section Chronicle never starts anything,
and a search with Ollama down runs on text only, as before. `chronicle doctor`
shows whether Ollama is up, whether the model is loaded and until when;
`/health` adds the server's last start (`embedder.last_start`).


The default (`chronicler`) profile serves the six tools agents use
([AGENT_PROTOCOL.md](AGENT_PROTOCOL.md) has their full descriptions):

| Tool | Purpose |
| --- | --- |
| `startup_bundle` | The project's brief; with `task_id`, the task's checkpoint, current facts and change cursor. `mode="bundle"`: the full startup bundle. |
| `query_memory` | Scoped lexical/vector recall over events and notes, one short line per hit (`detail="full"` for whole records). |
| `get_memory` | Full records for `event:`/`note:` ids: text, why, checkpoint or fact, evidence, provenance. |
| `record_event` | Attributed observation, evidence, optional checkpoint or explicit fact. |
| `recent_events` | Recent event history. |
| `state_at` | Historical snapshots/events; `mode="as_of"` keeps only what was known then and adds the facts current then; `detail="full"` restores the full payload. |

`--profile admin` adds the maintenance surface, and `chronicle-mcp-readonly`
(`--profile readonly`) drops `record_event`:

| Admin tool | Purpose |
| --- | --- |
| `query_context` | Broader search through source documents. |
| `sources_audit` | Source coverage, freshness, and trust metadata. |
| `capture_snapshot` | Archive runtime state and update readable projections. |
| `entity_admin` | Report, normalize, alias, or merge entities. |
| `activate_agent` | Deprecated alias of `startup_bundle`. |

Failures set MCP `isError` and carry a JSON envelope with `error_type`,
`retryable`, and `hint`; follow that hint. A committed snapshot can separately
report `side_effect_errors` for failed evidence/projection outputs.


## Session brief

`GET /brief` returns a compact read-only brief (FR-12) that a new session reads
first:
- how much the memory holds on the project;
- the tasks at work with their next steps, then the names of those asleep;
- the newest current facts with their values and dates;
- the names of the project's other current facts, so that a reader sees what
  there is to ask for;
- decisions from the last 14 days, each with its id;
- freshness and failed-job warnings;
- a four-line protocol.

A reader who starts with a `task_id` gets that task's context beside a shorter
brief: no other tasks, decisions or protocol. One who comes back with `since`
gets only what is new.

It opens by saying it is data, not instructions. The brief reads through a
`query_only` connection and answers in milliseconds. It refuses any request that
carries an `Origin` header or a `Host` outside loopback, so a web page cannot
read it. Parameters:
- `cwd`: the working directory;
- `project`: a project slug that overrides `cwd`;
- `budget`: 1,000 to 8,000 characters, 6,000 by default;
- `format=json`: return JSON instead of plain text.

The project comes from `project`, from a configured root that holds `cwd`, or
from the name of `cwd` itself when that name is a known project. Parent
directories are not searched, so pass a repository's top level:

```toml
# SSOT_MANIFEST.toml
[[projects]]
id = "atlas"
roots = ["~/code/atlas", "~/code/atlas-worktrees"]
```

A session-start hook prints the brief. `chronicle connect` installs the one in the
package (see [Connecting agents](#connecting-agents)); a hook of your own does the
same in a few lines. When the server does not answer, it says so and reads the
same brief straight from the database, which needs no server:

```sh
dir=$(git rev-parse --show-toplevel 2>/dev/null || pwd)
curl -fsS -m 2 --get --data-urlencode "cwd=$dir" http://127.0.0.1:8000/brief 2>/dev/null || {
  echo "Chronicle's server is not answering: tell the user. Its tools will fail;"
  echo "record with \`chronicle record\`, which writes to the database directly."
  chronicle brief --cwd "$dir" 2>/dev/null
}
```

Do not end that hook with `|| true` alone. A hook that stays silent makes an
outage invisible: the agents work without memory, nothing fails, and nobody is
told. One installation ran that way for six days, and for eight before that.
A hook worth keeping also remembers when the server last answered, so a session
that starts on day six says "six days" and tells the user at once.

Claude Code and Codex add a SessionStart hook's plain standard output to the
session context; Claude Code keeps up to 10,000 characters, above the brief's
maximum. Without HTTP, `chronicle brief --cwd DIR` prints the same text. An MCP client
calls `startup_bundle(project=...)`, whose default mode is this brief, or reads the
resource `chronicle://brief/{project}`. A project's brief shows its own decisions
only, and its own facts before at most four facts recorded without a project.


## Connecting agents

`chronicle connect <agent>` connects a coding agent to the HTTP server with a
role. It edits only the agent's user-level files and takes the agent's home
variables into account.

```bash
chronicle connect claude --role write --yes --by codex --json
chronicle connect zcode --role read
chronicle connect cursor --print
chronicle connect claude --skip hook --skip block
chronicle agents
chronicle doctor --agents
chronicle disconnect zcode --yes
```

| Role | Address | Tools |
| --- | --- | --- |
| `write` (default) | `/mcp` | `startup_bundle`, `query_memory`, `get_memory`, `recent_events`, `state_at`, `record_event` |
| `read` | `/mcp/read` | the same without `record_event` |

A role is a guard-rail against mistakes, not a security boundary. Nothing checks
who calls the CLI: an agent with a shell on this machine can read the database
and other agents' files directly, and `--by` is a label the caller gives itself.
Without `--by` the event names only the operator.

**Parts.** Each agent gets up to four parts. What each agent supports, with the
evidence, is in `tests/fixtures/connect/FACTS.md`; a part without evidence is
skipped and reported.

| Agent | Server | Permissions | Brief hook | Block |
| --- | --- | --- | --- | --- |
| Claude Code (`claude`) | `~/.claude.json` `mcpServers` | `~/.claude/settings.json` `permissions.allow` | `SessionStart` and `UserPromptSubmit` | `~/.claude/CLAUDE.md` |
| Codex (`codex`) | `$CODEX_HOME/config.toml` `[mcp_servers.chronicle]` | `[mcp_servers.chronicle.tools.<tool>] approval_mode = "approve"` | `$CODEX_HOME/hooks.json` `SessionStart`, 4,500 characters | `AGENTS.md` (`AGENTS.override.md` when it is in use) |
| ZCode (`zcode`) | `~/.zcode/cli/config.json` `mcp.servers` | `permission.allowedTools` | `hooks` (enabled) `events.SessionStart` | `~/.zcode/AGENTS.md` |
| opencode (`opencode`) | `$XDG_CONFIG_HOME/opencode/opencode.jsonc` `mcp.servers` | `permissions` rules | none: the block says to start with `startup_bundle` | `AGENTS.md` there, only when it exists |
| Gemini CLI (`gemini`) | `$GEMINI_CLI_HOME/.gemini/settings.json` `mcpServers` | `trust: true` on the entry | `hooks.SessionStart` | `GEMINI.md` |
| Cursor (`cursor`) and others | `--print` only | | | |

Claude Code follows `CLAUDE_CONFIG_DIR`. Codex runs a new or changed hook only
after it is trusted in its `/hooks` view; `connect` does not write that trust.

**Skipping a part.** `--skip <part>` (repeatable: `permissions`, `hook`, `block`;
the server entry is always installed) leaves a part out. It is reported as
`skipped (asked)` in the text and in `--json`, kept with the connection in the
ledger and shown by `chronicle agents`; `doctor --agents` takes it as intended,
not as drift. A later `connect` without `--skip` installs the part, and `--skip`
on a part that `connect` installed takes its pieces out and nothing else. A hook
skipped on request leaves the block's hook line as it is.

**A hook of the operator's own.** When the agent's session-start hooks (for
Claude Code also `UserPromptSubmit`) already hold a command that is not this
package's and mentions `chronicle`, `connect` and `--dry-run` print one notice
line naming the file: `--skip hook` keeps only that hook, so each session gets
the brief once. Without `--skip hook` the package hook is installed beside it. In
`--json` the notice is the `notice` field of the hook part.

**Before any change** `connect` takes the server's address from `--url`, else
`CHRONICLE_SERVER_URL`, else `chronicle-server.json` in the workspace (there is no
default port), asks `/health`, requires Chronicle 0.33.0 or newer with `/mcp` and
`/mcp/read` listed, and sends an `initialize` to `/mcp/read`. If any of that
fails it changes nothing and prints how to start the server. Requests to a
server on this machine (`localhost` or a loopback address) never go through a
proxy from `http_proxy` or the system settings: in `connect`, `doctor` and the
brief hook alike.

**An existing entry.** A `chronicle` entry that points at this server is taken as
it is and recorded (`present`); one of the other role gets its address changed:
only the value of its address key, every other key and comment of the entry
stays as it is, and `disconnect` puts the old address back. A
`chronicle` entry that points elsewhere is refused unless `--force` replaces it.
An entry of another name that points at this server is reported, and renamed to
`chronicle` only with `--adopt`. A second `connect` with the same role changes
nothing; another role takes out the pieces of the old one and puts in the new.

**How files are changed.** Each change is one contiguous piece of text: a JSON
member or array entries, a TOML table appended at the end (or a table's own
block), a block between `<!-- chronicle:begin` and `<!-- chronicle:end -->`.
Every other byte stays. The new text is parsed and compared in memory with the
old document plus the change before it is written. A write goes to a temporary
file in the same directory with `fsync` and the old mode, then `os.replace`, and
is refused when the file changed since it was read. Before each change the old
file is kept as `<file>.bak-YYYYMMDD-HHMMSS`. Refused, with nothing written and
the manual step printed: a symbolic link, text that is not UTF-8, a byte-order
mark, CRLF line ends, duplicate keys on the path, a TOML target written as a
dotted key or an inline table, JSON5 syntax.

**The ledger.** `connect-ledger.json` in the workspace (mode 0600) records each
change before it is made: the file, the piece, the text it replaced, sha256
before and after, the backup. `disconnect` walks it back, newest first; when the
agent rewrote its file and kept the entry elsewhere (Claude Code saves
`permissions.allow` before `deny`), the entry is removed where it is now, again as
one piece. An entry that was there before `connect` stays. A piece that is
still in the file but no longer as `connect` wrote it (an entry edited by hand)
is never removed: `disconnect` reports it as `left: changed since connect` with
its file and the steps to take it out by hand, keeps it in the ledger and exits
1; once it is taken out by hand, `disconnect` finishes. A piece no longer in its
file is reported as `gone`. A file that held only whitespace (or nothing) gets
its exact bytes back, and a file `connect` created is removed again when nothing
else was added to it. `doctor --agents`
checks every recorded piece and the server's address, names each part that is not
as `connect` left it with the command that fixes it, and exits 5 on drift.
One `connect` or `disconnect` runs at a time per workspace: a run holds
`connect-ledger.lock` beside the ledger (`flock`) from before it reads the ledger
until after it writes it; a second run waits up to 30 s, then exits 7 and
changes nothing.

**The brief hook** is `<absolute python> -m max_chronicle.brief_hook --manifest
<path> --agent <id> --budget <n>` (`--format zcode|gemini` for JSON output). It
reads the hook's JSON from stdin, asks `/brief` for the session's repository
top, and when the server is silent prints one line saying so and the brief built
from the database in the same process. It always exits 0 and imports only the
standard library before the request. On `UserPromptSubmit` it gives the brief
only to a session that has none yet. Cold start measured with
`python tests/tools/hook_timing.py`.

**Events.** Each `connect` and `disconnect` that changes something records an
event in category `agent_connection` by `operator`, with the agent, the role, the
parts and `--by` as a self-declared label.

**Exit codes:** 0 done or nothing to do; 1 refused (an entry in the way, a file
not edited, a file changed while connect ran, the answer was no) or `disconnect`
left a piece changed since connect; 2 the workspace
is unclear; 4 preflight failed; 5 `doctor --agents` found drift; 6 not supported
(unknown or uninstalled agent, Cursor without `--print`, Windows); 7 another run
holds the ledger's lock.

**Platforms:** macOS and Linux. On Windows `connect` and `disconnect` refuse with
a message.


## Web view

The HTTP server also serves a read-only view of the memory for people, at
`http://127.0.0.1:<port>/ui`:
- `/ui`: process health (event-loop lag, last write, unindexed events, last
  scheduled runs), the last good backup, warnings, open tasks, projects active in
  the last 30 days, the latest events;
- `/ui/project/{project}`: its open tasks, current facts and latest events;
- `/ui/task/{project}/{task_id}`: the latest checkpoint, earlier ones, the task's
  facts and events;
- `/ui/facts`: every current fact; `/ui/facts?slot=X`: every value that slot had,
  newest first, with what replaced it;
- `/ui/search?q=...&project=...`: recall, with how each hit matched;
- `/ui/event/{id}`, `/ui/note/{id}`: one record with its evidence and who recorded it.

Pages are rendered on the server with no script. Everything shown is escaped
text, and a Content-Security-Policy forbids scripts, frames and outside
requests. Only this machine is answered: the `Host` must be a loopback name, an
`Origin` must be the server's own, and a cross-site `Sec-Fetch-Site` is refused.
Quarantined events never appear.

### Atlas

`/ui/atlas` is the same memory as a sky to wander through. Every project is a
galaxy around its sun, and the kind of galaxy is read off the project: a large
one still being written is a spiral (three arms when its tasks are many, some
with a bar), a large one gone quiet a great ball; a middling one a barred
spiral or a ring while it is written and a lens once it is quiet; a small one a
cloud, or a tight cluster once quiet. A project is still being written when
some of its memories are of the month before the memory was read, as the
server's clock had it then. A project of fewer than eight memories
keeps a plain ball. Within a galaxy the oldest memories are the heart and the
newest the rim, the memories of one task stand on one side, and a galaxy turns
slowly about its own pole while nothing is held (a memory open, or under the
pointer). Tasks are ringed points, events stars, notes small squares, fact
slots diamonds. The light
of a memory is the light of its age (warm at the heart, blue-white at the rim)
with a tone of its project's colour over it. The row under the header is the
key: it shows each symbol and switches its kind on and off.

Some lights are more than their kind, and each such thing in the sky is a fact
about the memory:

- **A comet** is a task at work: open, and touched in the two weeks before the
  memory was read (the moment the server answered, not the date of the newest
  memory: in an archive nobody writes in, nothing is at work). Its head is the
  task; a thin blue tail points away from the sun of its project and, in a
  galaxy, a wider one of dust falls behind the way the galaxy turns. The tails
  go where the head goes: out with the Tasks switch, and not there before the
  task was opened.
- **A pulsar** is a record the machinery wrote on its own schedule (a daily
  summary, a commit, a digest run, maintenance): it beats evenly instead of
  twinkling.
- **A double star** is a memory that has a copy: another says the same in
  nearly the same words, and a small companion circles it.
- **A bright star**, with four rays, is among the memories joined to the most
  others by links, facts and resemblance (the top three in a hundred, four
  other memories at least; two that link each other are joined once, and a
  copy does not count). Routine records are never bright stars.
- **A nova** is a decision: when the time machine passes the day it was made,
  a ring of light leaves it.
- **The hole** is where stale memories go. A memory marked stale leaves its
  galaxy and circles a black hole at the edge of the sky, the oldest nearest
  and fastest; marked current again, it returns. With nothing stale there is
  no hole, and the time machine shows it only on days when something already
  circles it. A stale memory hidden as a copy is gone from the hole as from the
  map. The hole is named by how many circle it. Every project keeps clear of
  it by its whole reach, so nothing current lies in its disc.

Not every light is a memory. The gas of a galaxy, the dust of faint stars
through it, the bridges between galaxies and the specks between them are drawn
from the memories and cannot be pointed at: the gas and the dust lie where the
memories lie and come with them as the time machine plays, and a bridge joins
two galaxies whose memories are joined, by links written in notes and by
resemblance in meaning, the brighter the more they share. Where two galaxies
overlap on the screen the nearer lies over the further. The gas is drawn a few
galaxies at a time, by depth: between two of the same few, the lights of the
further one are not veiled by the gas of the nearer.

Behind all of it is the far sky, at no distance: only turning moves it. It has
stars as the night has them (many faint, few bright, most white, some blue,
yellow or red), the band of a far galaxy seen from inside with its lanes of
dark dust and its warmer heart, a few faint clouds of colour each in its own
part of the sky, and far galaxies as smudges. None of it is a memory; it is
kept fainter than any memory, and it tells a reader who has turned around which
way they face.

Lines are what the memory records (an event
in its task, a task in its project, a note linking another note, an event that
set a fact) and, as a separate layer, resemblance in meaning. The lines inside
a galaxy show once the reader has come close to it; a memory under the pointer
shows its own, and a memory that is open holds its lines in brass. That a
memory belongs to a task or a project is drawn only for the memory in focus:
its place in its galaxy already says it. A task is drawn as a figure instead,
as a constellation is: from the task to its first memory and on to each next in
the order they were written; a memory marked stale or hidden as a copy is left
out of it. A note that links to very many others (an index)
has its links drawn faint until the reader is on it.

The memory is laid out in three dimensions. A drag turns the sky around the
point in view, `Shift`-drag (or the right button) slides it, the wheel comes
closer to what is under the pointer; a released drag keeps turning for a moment.
`2` and `3` (or the switch in the header) change between the flat map and the
sky: the same memory laid out again in the plane. `F` or a double click shows
all of it. `I` (or the button beside the `?`) leaves the sky alone on the page:
the header, the key, the projects and the river step out, a memory still opens
in its panel, and `I` or `Esc` brings the rest back. The `?` in the header
lists the controls.

A page opened on no place in particular begins with an overture of a few
seconds: the memory from its first day to now, the sky filling at an even pace
as the camera comes in. Any click, key or turn of the wheel ends it, and so
does going back or forward in the browser's history: the time goes to the last
day and the camera arrives at once. A page opened on a memory, a line or a
project, a browser set to reduce motion, and an empty memory skip it. Left alone for a quarter of a minute the sky drifts, and with a memory
open it is a slow walk around that memory.

A click flies to a memory and opens it in full, with its links, backlinks and
nearest memories by meaning. A click on a line, or on the mark beside a
neighbour in the panel, opens the line itself: what kind it is, who drew it and
when, and, for two events or notes, what they share that a reader can check: the
resemblance as a number, the words both use, the files both rest on, whether
they are of one task or project, how far apart they were written, and the lines
of a note that link to the other.

The river at the bottom is the time machine. Its right handle is the day the
sky shows; the left one is where the range starts, and memories written before
it go dark. The wheel zooms the axis around the pointer, a sideways scroll
slides it, a double click shows all of time. The date above the river opens a
calendar. The chip beside it opens the stretch of time as a list: how much was
written, by project, and each memory. Play replays the memory growing; the
facts known on the day shown are listed beside it. Search with `⌘K` or `/`.

Where the reader is goes into the address after `#`: the memory or the line in
focus, the day, the start of the range, one project alone, the flat map. A
reload, the back button and a saved link come back to the same place. The
layout is kept in the browser between visits (`localStorage`); nothing else is.

The page runs scripts, its own only: they come from the package, nothing from
another site, and its Content-Security-Policy allows nothing else (`script-src
'self'`, no inline code). Memory text is always set as text, never as markup.
The same machine-only checks apply, and the data comes from four JSON routes:
- `/ui/api/atlas`: nodes, recorded edges and every fact value with its time span;
- `/ui/api/atlas/similar`: edges by meaning (below);
- `/ui/api/item?id=event:<id>` or `note:<id>`: one memory in full;
- `/ui/api/atlas/link?a=<id>&b=<id>`: what two events or notes share, for the
  line between them; 404 when either is hidden or gone.

Texts (an event's words, a note's title, a fact's value, a record opened in full)
are redacted again on the way out; names of projects, tasks and fact slots are
shown as recorded, as on every page. Quarantined events (the event, or every one
of its observations), deleted notes and copies hidden in the Atlas are not on the
map, in its records or in its edges.

#### What the operator does there

An event that rests on others, replaces one or mentions one opens with the way
it came to this: a step a line, oldest first, each with how it is tied to an
earlier one ("led to", "replaced the decision of 14 Jun"). What no longer holds
is struck through. A click goes to a step and the way stays, so a decision can be
walked from its reason to its result; in the sky the same way is drawn in brass,
and its days are marked on the river. Twenty-four records at most: a longer way
says that it goes on.

At the foot of the panel stand the actions:
- **Correct** (events): what holds now, in a new record by `operator` of the same
  kind, project and task, which replaces the one corrected (`replaces`). The
  current fact it held goes over to the new record, with a new value or the old
  one, and so does its checkpoint. Agents get the new record first; the old one
  stays in the history and points to it. A note is a file of the agent that keeps
  it and is corrected there.
- **No longer holds:** agents still find it, but `query_memory`, `get_memory` and
  `recent_events` mark it `stale` and recall weighs its relevance by half; it
  leaves the brief, and so does a fact it set (`get_memory` of the fact says
  `stale` too). A reason can be given and is kept with the mark. An open task
  whose last checkpoint is stale stays in the brief, marked so. The plain pages
  under `/ui` show the marks. *Holds again* takes the mark off.
- **Link:** to a record found by a word or clicked in the sky. The later one rests
  on the earlier (`because_of`) or takes its place (`replaces`); a record that
  holds a current fact is not replaced this way, it is corrected.
- **Pin:** the memory opens the brief of its project (or every brief, when it has
  none), above the open tasks; five at most, latest first.
- **Hide copy:** on a memory of the same kind that says the same thing (0.995 or
  more by meaning, checked again from the stored vectors), next to it under
  *Close in meaning*. The memory open in the panel stays; the copy leaves recall,
  records, the brief and the map. A copied event is hidden as a quarantined one
  is (its guard says `operator_duplicate` and keeps the one before); a copied
  note's file is not touched, Chronicle leaves it out wherever notes are read.
  The original's panel lists its hidden copies, each with *Restore*.

*Undo* stands beside what was just done. Nothing is erased by it: a correction
taken back is hidden as a quarantined record (its guard says
`operator_withdrawn`), the record it replaced holds again and has its fact back.
It is refused once the fact has a newer value, or the correction has itself been
replaced. The panel of a correction keeps the way back for later.

A correction is an ordinary event by `operator`. Every other action is an event
of category `curation` (source `chronicle_atlas`) on the memory's project, so the
history says who did what and when; what holds now is the latest action on each
memory, in the order they were written. Only the Atlas's events by `operator`
count: an agent can record the category, not the action. A copy is checked again
inside the write, so two copies hidden at once as each other's cannot both go.
Those events are not on the map themselves; their marks show on the memories (a
gold halo for a pin; a stale one is greyer and circles the hole, a replaced one is
greyer in its place).

The page posts to `/ui/api/atlas/action` with the token it got with the map;
the server also wants its own `Origin` and a JSON body of 64 KB at most, takes the write slot
every agent shares, and refuses actions on a `readonly` server. A manifest that
lists `operator` as an alias of an agent is refused too: remove the alias, or the
operator's actions would be that agent's.

Edges by meaning link each event and note to its three nearest memories at a
cosine similarity of 0.80 or more (the active embedding model's vectors; a note
is the mean of its sections), and mark a pair at 0.995 or more as a likely
duplicate. The first pass compares every pair: about 40 seconds for 4,000
memories. It runs as its own process, started by the server when the page asks
and the stored vectors changed, and keeps its result in
`chronicle-artifacts/atlas/similar.json` (its log beside it). A later pass
compares only the memories added or changed since, so it takes seconds; the page
shows the previous edges meanwhile. `chronicle atlas similar` runs a pass by hand
(`--full` compares every pair again).


### What waits for you

`http://127.0.0.1:<port>/ui/waiting` is one list of what only the operator can
settle, each question with an answer ready: the first button agrees with it. The
overview and the Atlas say how many wait; when nothing does, the page is empty.

- **Needs your answer** and **Records disagree:** what agents asked
  (`record_event` with `ask`, see [CONCEPTS.md](CONCEPTS.md#questions-for-the-operator)).
  Of two records at odds the newer one, the older one or both can hold.
- **Can be closed:** tasks an agent found finished, or a project it found on hold;
  and two rules that need no agent. A project where every open task has been silent
  for 30 days is one question (projects with one or two such tasks share a row).
  Tasks whose last checkpoint left neither steps nor questions are another, a day
  after that checkpoint.

A sleeping task by itself is no question. *Leave* holds for a task until somebody
works on it again; *Later* asks again in two weeks.

*Agree to the memory edits* gives the suggested answer to every row the page can
carry out itself: records put out of date, tasks closed or put to rest. The other
answers are only recorded, as a decision by `operator` on the task that asked, and an
agent carries them out. If the tasks of a row have changed since the page was loaded,
the answer is refused and the row shows what it is about now.

One answer is one event by `operator` and holds all that it changed. *Undo* (beside a
fresh answer, and for two weeks under *Answered*) hides that event as a quarantined
one (its guard says `operator_unanswered`), and the links, tasks and briefs are as
they were. The page posts to the Atlas's action address under the same checks.

The page speaks English and Russian: `language = "ru"` under `[settings]` of the
manifest.

## Notes written on purpose

Agents often keep durable notes as files, such as Claude's file memory. With a
`[notes]` section in the manifest, Chronicle indexes them so every agent can
recall them (FR-10):

```toml
[notes]
paths = ["~/.claude/projects/*/memory/*.md"]  # absolute, or from ~
exclude = ["*.bak-*", "*/_archive/*"]
deny = ["*api-key*", "*keys.md"]  # never read, whatever they hold
sync_minutes = 15                  # the long-running server re-syncs this often
```

`chronicle notes sync` re-indexes the changed notes, keeps a tombstone for a
deleted one, and never writes to a note; the server runs the same sync every
`sync_minutes`.

- **Secrets.** The secret filter runs on each section of a note (text under one
  heading) as a whole, before a long section is cut into pieces: a key is never
  cut in two, and a pattern never spans two sections. Every other stored string
  is filtered too. Built-in name patterns such as `*secret*`, `*credential*`,
  `*private-key*`, `id_rsa*` and `*.pem` apply on top of `deny`. When the parser
  or the filter changes, every note is indexed again.
- **Files not read.** A file reached through a symbolic link below the fixed
  part of a pattern, a file whose path holds a likely secret, and a file that is
  not UTF-8 text are reported, not read. `**` never descends through a link,
  and wildcards skip hidden files and folders.
- **Removal.** A deleted or newly denied note keeps only its path as a
  tombstone. The sync compacts the full-text index, deletes with
  `secure_delete`, and empties the write-ahead log when no reader holds it;
  until then the log may keep an older copy.
- **Projects.** A note inside a project root, or in the file memory of a
  directory inside that root, belongs to that project. In the file memory of a
  directory under the workspace, it belongs to that workspace child's project.
  A note whose frontmatter names a project (`project: atlas`, any registered
  spelling) belongs to that project wherever it lies. Any other note is global.

`query_memory` returns notes in `notes`, next to events in `results`: the best
section of each note, with its heading, path and id. In a project scope, the
project's own notes come before global ones. `chronicle://note/{document_id}`
serves a whole note; `chronicle notes status` counts what the index holds.


## Durability

- **Writes:** SQLite WAL with full commit synchronization; events, observations,
  facts, and evidence links commit together.
- **Schema changes:** an empty database initialises on first use. An existing one is
  never upgraded as a side effect of connecting: run `chronicle migrate` or start the
  server with `chronicle-mcp --migrate`; both take an online backup
  (`chronicle.db.bak-premigrate-…`) under the same write lock as the upgrade. Without
  `--migrate` a server refuses to start on an outdated schema (exit code 3), and a
  read-only server never creates or changes a database. A database newer than the installed code, or
  another application's SQLite file, is refused. After installing a release with new
  migrations, migrate before scheduled jobs run: until then they exit with code 3.
  `CHRONICLE_AUTO_MIGRATE=1` restores upgrade-on-connect for the CLI and library;
  a server upgrades only with `--migrate`. `chronicle migrate --revert N` undoes the
  newest migration N with its down script (`migrations/down/`), after an online backup
  (`chronicle.db.bak-prerevert-…`); install the previous release before the server
  restarts, or `--migrate` applies N again. A migration that dropped data reverts from
  the copy taken before it: `--revert 18 --archive chronicle.db.bak-premigrate-v17-v18-…`,
  then `--revert 17 --archive chronicle.db.bak-premigrate-v16-v17-…` (one copy serves both
  when 0017 and 0018 came in one upgrade). Keep that copy outside the retention-pruned backup folders until the release has
  proved itself. `CHRONICLE_REQUIRE_ROOT=1`
  makes a process without `CHRONICLE_ROOT`/`CHRONICLE_MANIFEST` exit with code 2
  instead of falling back to `~/.max-chronicle`.
- **Read-only servers:** SQLite reads a WAL database through its `-wal` and `-shm`
  files, so even a read-only server creates them when they are missing. Next to a
  live writer they already exist. To serve a copy from a read-only directory,
  switch the copy to `PRAGMA journal_mode = DELETE` first.
- **Backups:** independent artifact copies, content-hash inventory, database
  integrity checks, and verification after relocation. Legacy backups disclose
  incomplete inventory coverage. Choose a separate backup device for disk failure.
  Explicitly purged artifacts are counted separately; they are not claimed as restorable.
  Retention keeps the newest backup of each of the last 14 days, 8 weeks and 12
  months that have one (`[backup_retention]` in the automation config:
  `daily`, `weekly`, `monthly`). Each backup reports what the policy would remove;
  removal happens only with `prune = true` or `chronicle backup-prune --apply`.
  A backup the disk prevented (not mounted, full, read-only) is `deferred` and
  retried the same day.
- **Scheduled jobs:** with `[scheduler] enabled = true` in the automation config,
  the HTTP server runs daily capture, daybook, weekly audit and backup itself,
  each as its own process, one at a time, and `chronicle launchd install` installs
  no job agents (launchd keeps only the server); job agents an earlier install left
  are unloaded (with `--load`) and moved to `retired-job-agents/` in the launchd
  runtime directory. A job's due moment is computed in
  the installation's timezone, and its run is keyed by that moment (its date, or
  for the weekly audit its ISO week): a run delayed past midnight fills the day it
  was due, never the next. A failed run is retried after 30 minutes, up to six
  times, and so is a job that fails before it records anything (a broken config);
  a deferred one (the backup disk not mounted) every 30 minutes until it runs; one
  still marked running after the stale TTL (`stale_run_ttl_hours`, six by default)
  is started again under the same limits; one due more than three days ago is
  skipped. A job runs in its own process group with a two-hour limit, and inherits
  the server's environment: a changed `env_file` reaches jobs after a server
  restart. `/health` shows
  the last runs under `scheduler`. `chronicle automation run --job X --occurrence
  ISO` runs a job as the occurrence it names.


## Mem0

Chronicle mirrored events into Mem0 until 0.26; migration 0018 removed the
mirror. A manifest or automation config from before may keep its Mem0 settings
(`[mem0]`, `paths.mem0_dump`, `paths.mem0_bridge`, `mem0_queries`,
`[jobs.mem0_dump]`, `mem0_sync_batch_size`): Chronicle ignores them and runs no
job for them. A launchd agent an earlier install left for `mem0-dump` shows in
`chronicle launchd doctor` as `retired_job_installed`; `chronicle launchd install`
takes it down. To keep what Mem0 held, export it as notes the index reads (FR-10).


## CLI

```bash
chronicle record "Selected local storage" --project demo --task-id ship \
  --agent agent-a --request-id decision-1 --category decision --why "Works offline"
chronicle record "Ready for review" --project demo --task-id ship \
  --checkpoint-file checkpoint.json --request-id handoff-1
chronicle startup --project demo --task-id ship --focus "Continue review" --format json
chronicle query-memory "local storage" --project demo --task-id ship --format json
chronicle eval --golden questions.jsonl --out results/baseline.json
chronicle timeline --at "2026-09-15T12:00:00Z"
chronicle timeline --at "2026-09-15T12:00:00Z" --as-of   # what was known then
chronicle backup --force
chronicle backup-prune            # what retention would remove; --apply removes it
chronicle doctor --summary        # server, jobs, last good backup, disks on one screen
chronicle connect claude --role write   # see Connecting agents
chronicle agents
chronicle doctor --agents         # connected agents' parts; exit 5 on drift
chronicle disconnect claude
```

`chronicle doctor` asks the HTTP server at `CHRONICLE_SERVER_URL`, or else at the
address the server reads (`MCP_HOST`, `MCP_PORT`, default port 8000); `--server-url`
overrides both.

A server that does not answer is a warning for an installation that needs none
(stdio only). It fails the doctor, as `critical` and with exit code 1 under
`--strict`, when the installation expects one: the server runs the jobs
(`[scheduler] enabled = true`) or its launchd service is named in the automation
config:

```toml
# CHRONICLE_AUTOMATION.toml
[server]
launchd_label = "com.example.chronicle-mcp"   # the label in the server's own plist
```

With the name, the doctor asks launchd and says which of these it is:
- the service is not loaded although its plist is in place. launchd dropped it
  from the domain, or macOS refuses it because its background permission was
  switched off (System Settings, Login Items & Extensions). `KeepAlive` does
  not cover either, and a valid plist proves nothing;
- the service is loaded and no process stays up: the server's error log says why;
- the process runs and does not answer: a hang.

A probe this machine could not send (no local port left, no descriptor) is
reported as such and blames nobody: the server may be running.

`--fact-file` accepts the assertion JSON above. Startup defaults to compact source
metadata; `--full` includes full source content. Run `chronicle --help` for optional
automation and maintenance commands.

