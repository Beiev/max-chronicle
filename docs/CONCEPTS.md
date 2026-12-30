# Concepts

Chronicle keeps a few kinds of records. Every one names its author and when it
was recorded; none is rewritten when the world changes, a newer record replaces
it and the old one stays inspectable.

```text
            agent / CLI / MCP
                   |
             record_event ------------------------------.
          /        |          \                          |
     event    observation    fact (slot = value)    checkpoint
  (what, why,  (who said it,  current until a       (a task's handoff:
   evidence)    in which      newer fact names it    goal, completed,
                session)      in `supersedes`)       verification, open
                                                     questions, next steps)
     notes: files agents keep on purpose, indexed for recall (read-only)
```

- **Event.** Something that happened or was decided: text, `why`, category,
  evidence files (archived by content hash, secrets redacted). The same text
  recorded twice is one event with two observations.
- **Observation.** Who recorded an event, when, in which project, task, domain and
  session. Confirmations by other agents keep every author.
- **Fact.** A current assertion under a stable `slot` (`deployment.target`,
  `policy.capture`) with a `kind`: `observed`, `decision` or `assumption`. A fact
  stays current until a newer one names it in `supersedes`, or until it is
  retired; prose is never promoted into a fact on its own.
- **Checkpoint.** A task's handoff, attached to an event: goal, completed work,
  verification actually run, open questions, next steps, and the task's `status`.
  The latest checkpoint is what the next agent resumes from.
- **Task.** A `project` plus a `task_id`, shared by every agent on the work. It is
  `active` or `blocked` until a checkpoint says `status: completed` or
  `cancelled` (a `task.status` fact counts too; the newest statement wins), and a
  later checkpoint with next steps reopens it. An open task without any record for
  two weeks is `dormant`: it leaves the list of work, keeps its checkpoint, and
  wakes with the next record. Upkeep of the memory (category `maintenance`, such
  as a corrected fact) wakes nothing, nor does a question to the operator, and
  silence never closes a task. The operator can close tasks, or put a project's
  tasks to rest, on the page of what waits.
- **Link.** What a record rests on (`because_of`) and what it puts out of date
  (`replaces`), named by its author. A replaced event stays in the history, ranks
  below current ones and points to the record that holds.
- **Question.** What only the operator can settle (`ask`), asked in a record with
  the answer its author suggests. It waits on the operator's page.
- **Note.** A file an agent keeps on purpose (such as Claude's file memory),
  indexed section by section so every agent can recall it. Chronicle never writes
  to a note.
- **Evidence.** Files attached to an event, archived as content-addressed copies,
  or kept as a pointer when archiving is off. A pointer is not a copy.
- **Scope.** `domain` is a broad configured area; `project` and `task_id` identify
  the work. Recall, the brief and task context filter by scope.
- **Quarantine.** An event with `visibility = raw_only` (set by a memory guard) stays in
  the history but never reaches recall, briefs, task context, snapshots, `get_memory` or
  the web view.

A stored record is an attributed assertion, not a verified fact: its author,
evidence and kind stay visible so the reader can judge it.

## A handoff

MCP `record_event` arguments:

```json
{
  "text": "Offline recall implemented; vector evaluation remains",
  "why": "The next agent can continue from the verified lexical path",
  "project": "demo",
  "task_id": "ship",
  "request_id": "demo-ship-checkpoint-1",
  "checkpoint": {
    "goal": "Ship reliable recall",
    "completed": ["Implemented lexical search"],
    "verification": ["Offline search test passed"],
    "open_questions": ["Which vector threshold works for this corpus?"],
    "next_steps": ["Evaluate vector precision on representative queries"]
  }
}
```

MCP assigns a session identity automatically. Independent confirmations preserve
both authors and attachments even when the underlying event text is deduplicated.
`chronicle_status` acknowledges the event; `observation_id` identifies this
observation. `evidence` reports each attachment as archived, pointer-only, missing,
or skipped. A pointer is not an archived copy.


## Current knowledge and corrections

Supply an explicit `fact` object on `record_event`:

```json
{"slot": "project.status", "value": "active", "kind": "observed"}
```

The receipt includes `fact_id`. To change that scoped slot, include its current
ID in the next assertion:

```json
{"slot": "project.status", "value": "paused", "kind": "decision", "supersedes": "<current-fact-id>"}
```

A value that no longer holds and has no successor is taken out of its slot:

```json
{"slot": "project.status", "retire": true, "supersedes": "<current-fact-id>"}
```

Chronicle retains the old assertion and its evidence. Stale replacements fail
with an actionable error. Current recall excludes superseded assertions; historical
queries retain the event trail. Unstructured prose is never automatically promoted
into a fact, and assumptions are not silently converted into verified knowledge.


## Links between records

A record can name older ones when it is written:

```json
{
  "text": "Rotate logs daily",
  "project": "demo",
  "because_of": ["event:<the incident>"],
  "replaces": ["event:<the weekly rotation decision>"]
}
```

- `because_of`: this record rests on that one. It carries out that decision,
  follows from that finding, or corrects that record in part. An event, a fact or
  a note.
- `replaces`: that event no longer holds as a whole. Recall ranks it lower with
  `replaced_by`, the brief leaves it out of the decisions, and a replacement that is
  itself replaced leads on to the record that holds. Only events: a fact is replaced
  with `fact.supersedes`, in the same write when the old event holds a current fact.

The first eight characters of an id are enough when they are unique. A link to
nothing is refused and nothing is written. Two relations need no naming: a fact
that took another's place, and an id that a record's own words mention. Chronicle
guesses no others: what is merely similar is not linked.

`get_memory(ids)` shows a record's direct links; `trace="why"` follows them back to
the reasons and `trace="effect"` forward to what came of it. If a replacement was a
mistake, mark it stale in the Atlas: what it replaced holds again. The operator can
also draw a link there between two records that stand already, and take it back.


## Questions for the operator

An agent that finds two records at odds, or work that waits for a word of the
operator, asks in what it records:

```json
{
  "text": "Two decisions on who rotates the logs still read as current",
  "why": "The call of 18 December came later",
  "project": "demo",
  "ask": {
    "question": "Who rotates the logs?",
    "suggest": "The host",
    "was": "Every service its own",
    "now": "The host, for all of them",
    "if_agreed": {"replace": ["event:<the older decision>"], "by": "event:<the newer one>"}
  }
}
```

- `question`, `suggest` and `other` are what the operator reads and presses, in the
  operator's language; `why` is what the answer rests on. Of two records at odds
  `other` is that the older one holds; the page adds "both hold" by itself.
- `if_agreed` is what the memory then does by itself: `replace` puts records out of
  date (`by` names the one that holds; left out, it is this record, whose text then
  says in full what holds), `close` closes finished tasks, `rest` puts the tasks of
  a project on hold to sleep until somebody works on them again.
- Without `if_agreed` the answer is only recorded, as a decision by `operator` on
  the task that asked, and wakes that task for the agent that carries it out.

A question that could change nothing is refused when it is asked. It stops waiting
when it is answered, when its record is replaced, when its task is closed, or when
nothing is left of what it would change. No brief and no search says that something
waits: only the operator is asked. `get_memory` of the record tells the `answer`.


## One name per project, domain and agent

One project often gets written several ways (`status`, `chronicle`,
`max-chronicle`), and so do tasks (`Launch_plan`, `launch_plan`) and agents
(`Codex`, `codex-mcp-client`). Names match whatever their case, spaces and
underscores, and the manifest lists the other spellings of a project, domain
or agent:

```toml
[[projects]]
id = "atlas"
roots = ["~/code/atlas"]
aliases = ["atlas-app", "old-atlas"]

[[domains]]
id = "memory"
aliases = ["mem"]  # next to the domain's label and source_ids

[[agents]]
id = "claude"
aliases = ["assistant"]  # exact spellings
prefixes = ["claude"]    # claude-mac, claude-code, ...
```

A filter by any spelling finds what was written under every one of them
(FR-14): recall, task context, open tasks, current facts, the brief and
cursors. History is not rewritten: a write stores the canonical name and keeps
the given one as `actor_raw`, `project_raw` or `domain_raw`. The common agents
(claude, codex, glm, deepseek, gemini, opencode, transcript-analyst) are
built in; an `[[agents]]` entry with the same id replaces a built-in one. A
session that never names its agent is attributed to its MCP client, such as
`claude-code`.

