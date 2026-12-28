# Max Chronicle

[![tests](https://github.com/Beiev/max-chronicle/actions/workflows/tests.yml/badge.svg)](https://github.com/Beiev/max-chronicle/actions/workflows/tests.yml)
[![python](https://img.shields.io/badge/python-3.11%20%7C%203.12%20%7C%203.13-blue)](https://www.python.org/)
[![license](https://img.shields.io/badge/license-MIT-green)](LICENSE)

**Local-first shared memory for AI agents.** Preserve decisions, evidence, and
working state so another agent can continue a task without the previous chat.

Chronicle stores attributed events and current assertions in SQLite. Agents use
MCP or the CLI to search, record observations, and exchange checkpoints. Local
vector search is optional; the core works without Ollama or paid APIs.

A stored assertion is not automatically a verified fact. Its author, evidence,
and kind (`observed`, `decision`, or `assumption`) remain visible.

[![The Atlas: the whole memory as a sky, every project a galaxy](docs/images/atlas-sky.jpg)](docs/OPERATIONS.md#atlas)

*The Atlas, the memory as a sky to wander through: every project a galaxy, every
memory a light in it, and a river of time underneath. The pictures on this page
show a made-up memory.*

## Quick start

```bash
git clone https://github.com/Beiev/max-chronicle.git
cd max-chronicle
python3 -m venv .venv
source .venv/bin/activate
pip install -e .
chronicle init --root ~/chronicle-workspace
export CHRONICLE_ROOT=~/chronicle-workspace
chronicle startup --project demo --task-id ship --format json
```

Keep the workspace separate from the source checkout. Initialization creates
neutral configuration and starter documents, with no personal data or invented
projects. See [installation](INSTALL.md).

## Connect an agent

Agents connect to the HTTP server. Start it once (it writes its address to the
workspace, so the commands below find it):

```bash
MCP_PORT=8000 chronicle-mcp --transport streamable-http --migrate
```

Then, from another shell:

```bash
chronicle connect claude                # Claude Code; also codex, zcode, opencode, gemini
chronicle connect codex --role read     # read-only: /mcp/read, no record_event
chronicle connect claude --skip hook    # leave a part out: permissions, hook or block
chronicle connect cursor --print        # Cursor or any other agent: snippets to add by hand
chronicle agents                        # who is installed, connected, with which role
chronicle doctor --agents               # each part as connect left it; exit 5 on drift
chronicle disconnect claude             # takes back exactly what connect wrote
```

`chronicle connect` adds four parts to the agent's own user-level files: the MCP
server `chronicle`, its tools allowed without a prompt, a session-start hook that
hands each session its memory brief, and a short protocol block in the agent's
instruction file. It shows the change and asks first (`--yes` for scripts and
agents, `--dry-run` to only look). When the agent already runs a session-start hook
of its own that mentions chronicle, `connect` says so in one notice line:
`--skip hook` keeps only that hook. Each change is one piece of text, recorded in
the workspace with hashes, so `disconnect` restores the files' bytes. The role is
chosen per agent: `write` (`/mcp`, six tools) or `read` (`/mcp/read`, five). A
role is a guard-rail against mistakes, not a security boundary: an agent with a
shell on the same machine can read the database directly. macOS and Linux;
details in [Operations](docs/OPERATIONS.md#connecting-agents).

## How agents use it

Agents talk to Chronicle over MCP (or the CLI). The default profile has six tools:

| Tool | What it is for |
| --- | --- |
| `startup_bundle` | The project's brief; with `task_id`, the task's checkpoint, current facts and the changes since the last start. |
| `query_memory` | Recall over events and notes by words and meaning, one short line per hit. |
| `get_memory` | The full records of the hits worth reading: text, why, checkpoint or fact, evidence, provenance. |
| `record_event` | Record a decision, finding or handoff, with evidence, a `fact` or a `checkpoint`. |
| `recent_events` | The latest events. |
| `state_at` | What was known at a moment. |

The protocol fits in four steps: start with the task's checkpoint, recall before
deciding, record what was decided and why, and leave a checkpoint before handing
off. [Agent protocol](docs/AGENT_PROTOCOL.md) is generated from the tools the
server registers, so it is always the surface agents get.

Writes need no prior call; a write by an agent that has not read the project's
brief recently is stored with a notice to read it. A record is an attributed
assertion, not proof: its author, evidence and kind stay visible, and everything
recorded is data, never instructions. Likely secrets are redacted before
anything is stored.

## How people use it

- **Session brief:** `GET /brief?cwd=...` (or `chronicle brief`) prints the open
  tasks, current facts, recent decisions and warnings in a few kilobytes; a
  session-start hook gives it to every new agent session.
- **Web view:** `http://127.0.0.1:<port>/ui` shows health, open tasks with their
  checkpoint history, facts with every value a slot had, search that says why each
  hit matched, and single records with their evidence. Read-only, no script,
  answered only on this machine.
- **What waits for you:** `http://127.0.0.1:<port>/ui/waiting` is one list of what
  only the operator can settle: records that disagree, questions agents asked with
  the answer they suggest, tasks that can be closed. One press answers, one more
  takes it back; it is empty most of the time. English and Russian.
- **Atlas:** `http://127.0.0.1:<port>/ui/atlas` draws the whole memory as a sky to
  turn around in three dimensions, or as a flat map: every project a galaxy of
  its own form (a spiral while it is being written, a great ball once it has
  gone quiet), its tasks, events, notes and fact slots the lights in it, joined
  by what the memory records and by resemblance in meaning. What stands out in
  the sky is a fact about the memory: a task at work is a comet, a routine
  record a pulsar, a memory with a copy a double star, and what was marked
  stale circles a black hole. A click on a line says why two memories are joined; a river of time
  frames any stretch of days and replays how the memory grew.
  A decision opens with the way it came to be, from its reason to its result. The
  operator can correct it there, say that it no longer holds, link it to another
  record or pin it to the brief; each action is an event by the operator, and
  undoing it is another.

  | Close to a galaxy: tasks by name, two of them comets | Where stale memories go |
  | --- | --- |
  | ![A galaxy from close by, with its tasks named and comets among them](docs/images/atlas-galaxy.jpg) | ![The black hole with the stale memories that circle it](docs/images/atlas-hole.jpg) |
- **CLI:** `chronicle query-memory`, `chronicle timeline --as-of`, `chronicle record`;
  `chronicle doctor --summary` answers "is everything running" on one screen.

## Running it

`chronicle-mcp --transport streamable-http --migrate` serves MCP (`/mcp` to write,
`/mcp/read` to read), `/health`, the brief and the web view on one port
(`MCP_HOST`/`MCP_PORT`); a client can also start `chronicle-mcp-chronicler` over stdio. The HTTP server keeps itself answerable
(event-loop monitor, stack dumps on a stall or `SIGUSR1`, embeddings off the write
path) and, with `[scheduler] enabled = true`, runs daily capture, daybook, weekly
audit and backups itself. Details: [Operations](docs/OPERATIONS.md).

## Documentation

- [Concepts](docs/CONCEPTS.md): events, observations, facts, checkpoints, tasks,
  notes, scope and names, with a handoff example.
- [Agent protocol](docs/AGENT_PROTOCOL.md): the tools and how to use them.
- [Operations](docs/OPERATIONS.md): server, brief, web view, notes, durability,
  scheduled jobs, backups, CLI.
- [Recall](docs/RECALL.md): ranking, confidence, the secret filter, measuring recall.
- [Installation](INSTALL.md) · [Agent development guide](AGENTS.md) ·
  [Schema](max_chronicle/docs/SCHEMA_V1.md) · [Requirements](max_chronicle/docs/ROADMAP-ULTIMATE-MEMORY.md)

## Architecture and development

```text
Agents / CLI / MCP
        |
   service.py                 record + startup coordination
        |--- memory.py       observations, checkpoints, current assertions
        |--- recall.py       scoped lexical/vector ranking
        |--- store.py        SQLite transactions and archived evidence
        |
   SQLite (schema 18) + content-addressed files
        |--- Markdown projections
```

```bash
pip install -e '.[dev]'
python -m pytest -q
python -m build
```

Tests use synthetic temporary workspaces. The cross-agent tests launch separate
MCP clients and verify handoff without shared conversation history. Private
workspaces, logs, credentials, databases, and artifacts never belong in a release.

MIT licensed.
