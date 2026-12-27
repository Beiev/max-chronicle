# Chronicle Schema
> Current: schema 10. The filename is retained for existing links.

## Purpose

`chronicle.db` is the canonical local database for durable events, snapshots, entities, and ingest runs.

The core storage model:

- append-only events and snapshots
- generic entities and relations
- explicit ingest bookkeeping
- searchable text via `FTS5`

## Current Migration Level

Current operational database version:

- `PRAGMA user_version = 20`
- latest applied migration: `0020_event_links.sql`
- next migration number: `0021`

Migration `0007` adds the missing hot-path indexes for recent-event reads, outbox scans, latest situation lookup, and latest snapshot lookup.
Migration `0008` (memory v3) adds `entity_aliases`, the facts/episodes layer (`facts`, `episodes`, `fact_transactions`, `facts_fts`), `llm_calls`, and `recall_outbox`.
Migration `0009` adds `event_embeddings` (float32 BLOB vectors) backing the hybrid `query_memory` recall.
Migration `0011` rebuilds `events_fts` (event text and why only; no longer the project and domain slugs in `title` and `circumstances`) and `facts_fts` (now contentful) with ё folded into е, because FTS5's unicode61 tokenizer keeps the two apart.
Migration `0012` replaces `event_embeddings` with `event_vectors`, keyed by (event, embedding model key), so the index of a new model is backfilled beside the old one; existing vectors keep their model name as key.
Migration `0013` adds the note index (FR-10): `documents`, `document_chunks`, `document_chunks_fts` and `chunk_vectors`; `0014` adds `documents.index_version`.
Migration `0015` adds a unique index that holds each fact slot to one active value (W8); a database that already held several keeps the newest and retires the rest, with a transaction and a mutation log entry.
Migration `0016` names columns after what they hold. In `events`, `title` becomes `project`, `circumstances` `domain` and `imported_from` `written_by`; `task_id` and `visibility` (`default` or `raw_only`, the quarantine) become columns. `event_observations` gets `visibility`. `facts` gets `project`, `task_id`, `kind`, `event_id` and `observation_id`, and drops `relation` (it repeated `slot_key`), `confidence`, `reference_time_utc` and `group_id`; `facts_fts` indexes `slot_key`. The unused `v_chronicle_timeline` view goes. A pre-hook refuses a database whose dropped columns hold anything the others cannot give back. `payload_json.memory_guard` and `attributes_json` are still written, so `chronicle migrate --revert 16` (`migrations/down/0016_schema_v2_columns.sql`) returns to schema 15 without losing what was written since (a NULL `group_id` comes back as `[null,null]`, the same scope to every v15 reader).
Migration `0017` drops what nothing reads: `llm_calls`, `recall_outbox`, `reconciliation_runs` and `session_messages` (never written), the situation layer (`situation_models`, `lens_runs`, `scenario_runs`, `forecast_reviews`), `snapshots_fts` with its triggers, and two duplicate indexes. A snapshot's `recent_ledger` keeps the ids of the events it saw instead of copies; readers take each event as it is now, so one quarantined since stays out. An entry without the id of an event in the database stays a copy. `mem0_snapshot_hits` goes; `mem0_dump` stays. After the upgrade a full VACUUM returns the freed pages and switches the file to `auto_vacuum = INCREMENTAL`, so maintenance reclaims space with `incremental_vacuum`; a new database is switched the same way once initialised. `chronicle migrate --revert 17 --archive chronicle.db.bak-premigrate-v16-v17-…` (`migrations/down/0017_dead_weight.sql`) restores the tables, the index, and the snapshot payloads from the copy taken before the upgrade; nothing else changed, so nothing written since is lost.
Migration `0018` removes the Mem0 mirror: `mem0_outbox`, the `events` columns `mem0_status` and `mem0_error`, the sync keys (`mem0_status`, `mem0_error`, `mem0_raw`, `mem0_synced_at`) in event and observation payloads, and `mem0_dump` in snapshot payloads. Artifacts, automation runs and entities that name Mem0 are history and stay. `chronicle migrate --revert 18 --archive chronicle.db.bak-premigrate-v17-v18-…` (`migrations/down/0018_without_mem0.sql`) brings them back from the copy taken before the upgrade; the two columns come back at the end of `events`, events written since have none, and snapshots captured since get `mem0_dump = {"enabled": false}`. After an upgrade from v16 straight to v18 the one copy serves both reverts, newest first.

## Core Tables

### `entities`

Stable subjects such as projects, systems, assets, people, or documents.

Key columns:

- `id`
- `entity_type`
- `slug`
- `name`
- `metadata_json`

### `events`

Append-only durable facts and decisions.

Key columns:

- `occurred_at_utc`
- `occurred_at_local`
- `timezone`
- `event_type`
- `category`
- `entity_id`
- `text`
- `why`
- `payload_json`

Rules:

- `events` are never rewritten for meaning
- later corrections should be new events
- `why` is required whenever a decision or constraint exists

### `snapshots`

Point-in-time captures of system state.

Key columns:

- `captured_at_utc`
- `captured_at_local`
- `domain`
- `title`
- `focus`
- `summary_text`
- `payload_json`

### `artifacts`

Metadata for raw evidence and archived inputs.

Examples:

- exported JSON states
- digests
- source snapshots
- future asset manifests and repo captures

### `relations`

Typed links between entities.

Examples:

- `depends_on`
- `blocks`
- `generated_from`
- `belongs_to`

### `ingest_runs`

Operational audit log for imports and adapters.

Why it exists:

- idempotency
- forensic debugging
- tracking data freshness and failures

## Memory V2 Derived Tables

Schema v1 now also carries derived analytical tables without changing the truth rule:

### `normalized_entities`

Canonical alias groups for companies, projects, systems, topics, and later people.

`situation_models`, `lens_runs`, `scenario_runs` and `forecast_reviews` held
derived state models, lenses, what-if branches and their reviews; nothing wrote
or read them any more, and migration `0017` dropped them.

## Search Layer

Schema v1 creates:

- `events_fts`
- `snapshots_fts` (dropped in `0017`: nothing queried it)

This keeps lookup local and inspectable.

## Timeline View

`v_chronicle_timeline` combined events and snapshots into one ordered query
surface. Nothing read it, and migration `0016` dropped it; `state_at` and the
timeline commands query the tables.

## Invariants

1. Every durable record must have a stable timestamp.
2. UTC is canonical for ordering.
3. Local timestamp is stored for human reconstruction.
4. JSON payloads must pass `json_valid`.
5. Imports must be idempotent.
6. Derived analytical tables must never be treated as canonical truth.

## Transitional Import

Current import sources:

- `ssot-ledger.jsonl` → `events`
- `chronicle-snapshots.jsonl` → `snapshots`

This is bootstrap only.

Long-term writes should target Chronicle directly, not JSONL first.

## Note index (migrations 0013, 0014)

`documents` holds one row per indexed note file, keyed by a hash of its path:
source, canonical project (NULL for a global note), title, description, kind,
content sha256, size, file mtime, `deleted_at_utc` for a tombstone, and the
`index_version` of the parser and secret filter that indexed it (an older one is
indexed again). A deleted or newly denied note keeps only its path and file
stem, and loses its chunks; the sync compacts `document_chunks_fts`, deletes
with `secure_delete` and truncates the write-ahead log when no reader holds it.
Documents have no task or domain.

`document_chunks` are a note's sections (`Title › Section`), at most 1,500
characters each, cut from a section after the secret filter ran on all of it. `document_chunks_fts` indexes
heading and text with ё folded into е, like `events_fts`. `chunk_vectors` are
keyed by (chunk, embedding model key), like `event_vectors`, and cascade with
their chunk.

The files stay the source: `chronicle notes sync` re-indexes changed notes,
tombstones deleted ones, and never writes to a note.

## Shared agent memory (migration 0010)

`event_observations` retains each independent author/session/task observation of
an event, its evidence receipt, and optional checkpoint. A monotonic `seq` powers
scope-bound continuation cursors; old events are backfilled without changing IDs.
`request_id` is unique and bound to request content. A reconnect may change the
transport session while replaying the same committed request.

Explicit assertions use the existing `episodes`, `facts`, `fact_observations`,
`fact_transactions`, `fact_supersessions`, and `fact_mutation_log` tables. A fact
slot belongs to domain/project/task scope. Replacements require the current ID;
the old row is retired before its replacement is inserted, and linked to it; a
unique index (0015) allows one active value per slot, a missing project or task
counting as one scope. `current_facts` is a view,
not a separately rewritten truth store. `facts.kind` distinguishes
observations, decisions, and assumptions.

`event_links` (0020) holds what an event rests on (`because_of`) and what it puts out
of date (`replaces`), as its author named them; the observation keeps the same ids in
its payload.

Events, observations, fact mutations, and artifact links share one transaction.
Lexical/vector recall excludes superseded fact events, while historical reads
retain them. The legacy analytical tables went in `0017`; the current tool
surface does not produce speculative scenarios.
