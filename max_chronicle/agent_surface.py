"""What an agent receives: short recall hits first, full records on request.

Recall used to return every hit in full, with provenance, so a dozen hits
cost an agent thousands of tokens it mostly did not read. ``index_view``
turns a recall response into one line per hit — id, when, where, who, a
gist of the text, how it matched — and ``get_items`` returns the full
records for the ids an agent picks. Each hit says how much stands behind
it (``trust``): archived evidence, confirmation by more than one agent, a
single agent's assertion, or an assumption. Ids carry their kind: ``event:<id>``,
``note:<id>`` and ``fact:<id>`` (a brief prints fact ids); a bare id is an
event, or else a fact. What the operator marked in the Atlas comes along:
``pinned`` (to the brief) and ``stale`` (out of date, ranked lower); a copy
they hid is not there. A record that a newer one replaces says ``replaced_by``.
A full record comes with its links, and with the chain to its reasons or to
what came of it when that is asked for.
"""

from __future__ import annotations

from typing import Any

from . import curation, links
from .lexical import Term, coverage, excerpt, padded_text, query_forms
from .memory import FACT_SCOPE, event_provenance
from .notes import read_note
from .store import config_from_manifest, fetch_event, open_connection

GIST_CHARS = 240
MATCH_WORDS = 6  # of the query's words a hit holds, named in its match
MAX_GET_IDS = 20
INDEX_NEXT = "get_memory(ids=[...]) returns the whole record and what it is linked to."


def gist(text: str | None, limit: int = GIST_CHARS) -> tuple[str | None, bool]:
    """*text* on one line, cut to *limit* characters; and whether it was cut."""
    if not text:
        return None, False
    flat = " ".join(text.split())
    if len(flat) <= limit:
        return flat, False
    return flat[: limit - 1].rstrip() + "…", True


def match_line(channels: dict[str, Any], asked: int) -> str:
    """What speaks for a hit, in a few words: ``3 of 7 words (qa, qc, найм); meaning 0.61``."""
    words = channels.get("words") or []
    similarity = channels.get("vector_similarity")
    parts = []
    if asked and (words or channels.get("coverage")):
        parts.append(f"{len(words)} of {asked} words" + (f" ({', '.join(words[:MATCH_WORDS])})" if words else ""))
    if similarity is not None:
        parts.append(f"meaning {similarity:.2f}")
    return "; ".join(parts)


def trust(hit: dict[str, Any]) -> str:
    """What stands behind a recalled event, from its provenance.

    ``assumption``: its author marked the fact it set as an assumption; nothing
    attached outranks that. Otherwise, strongest first: ``evidence``, a copy of
    a source file was archived when it was recorded (the file backs the record;
    it does not prove the text); ``confirmed``, more than one agent recorded the
    same text; ``assertion``, one agent's word. A poisoned or mistaken record
    most often looks like the last.
    """
    provenance = hit.get("provenance") or {}
    observations = provenance.get("observations") or []
    summary = provenance.get("summary") or {}
    if any(fact.get("kind") == "assumption" for fact in provenance.get("facts") or []):
        return "assumption"
    archived = summary.get("archived_evidence")
    if archived is None:  # a provenance from before the summary
        archived = any((item or {}).get("status") == "archived" for observation in observations
                       for item in observation.get("evidence") or [])
    if archived:
        return "evidence"
    agents = summary.get("agents")
    if agents is None:
        agents = len({observation.get("agent") for observation in observations if observation.get("agent")})
    return "confirmed" if agents > 1 else "assertion"


def _said(hit: dict[str, Any], forms: list[Term], weights: list[float]) -> tuple[str | None, bool, str | None]:
    """The stretch of an event that answers the query, whether more was left out, and the field it is from.

    The text speaks for the record unless the reason, the checkpoint or a fact holds more of the query.
    """
    fields = [(None, hit.get("text")), ("why", hit.get("why")), ("checkpoint", hit.get("checkpoint")),
              *(("fact", f"{fact['slot']} = {fact['value']}") for fact in hit.get("facts") or [])]
    best: tuple[float, str | None, bool, str | None] | None = None
    for name, value in fields:
        text, cut = excerpt(forms, weights, value, GIST_CHARS)
        if text is None:
            continue
        held, _ = coverage(forms, weights, padded_text(text))
        if best is None or held > best[0] + 1e-9:
            best = (held, text, cut, name)
    if best is None:
        return None, False, None
    _, text, cut, name = best
    return text, cut or sum(bool(value) for _, value in fields) > 1, name


def _event_hit(hit: dict[str, Any], forms: list[Term], weights: list[float]) -> dict[str, Any]:
    text, cut, field = _said(hit, forms, weights)
    item = {
        "id": f"event:{hit['event_id']}",
        "when": (hit.get("occurred_at_utc") or "")[:10],
        "project": hit.get("project"),
        "task_id": hit.get("task_id"),
        "agent": hit.get("agent"),
        "category": hit.get("category"),
        "text": text,
        "from": field,
        "match": match_line(hit.get("channels") or {}, len(forms)),
        "trust": trust(hit),
        "fact": ", ".join(f"fact:{fact['id']}" for fact in hit.get("facts") or []) or None,
        "more": cut or None,
        "pinned": hit.get("pinned") or None,
        "stale": hit.get("stale") or None,
        "replaced_by": hit.get("replaced_by") or None,
    }
    return {key: value for key, value in item.items() if value is not None}


def _note_hit(note: dict[str, Any], forms: list[Term], weights: list[float]) -> dict[str, Any]:
    text, cut = excerpt(forms, weights, note.get("text"), GIST_CHARS)
    item = {
        "id": f"note:{note['document_id']}",
        "when": (note.get("modified_at_utc") or "")[:10],
        "project": note.get("project"),
        "title": note.get("title"),
        "section": note.get("heading") if note.get("heading") != note.get("title") else None,
        "text": text,
        "match": match_line(note.get("channels") or {}, len(forms)),
        "trust": "note",  # a file someone keeps on purpose; its author is the file's
        "more": cut or None,
        "pinned": note.get("pinned") or None,
        "stale": note.get("stale") or None,
    }
    return {key: value for key, value in item.items() if value is not None}


def index_view(response: dict[str, Any], *, limit: int | None = None) -> dict[str, Any]:
    """The recall *response* as an agent reads it: one list, best first, a line per hit.

    Events and notes are judged on one scale, so *limit* counts both.
    """
    forms = query_forms(response.get("query") or "")
    weights = [1.0] * len(forms)
    ranked = [(hit["score"], _event_hit, hit) for hit in response.get("results", [])]
    ranked += [(note["score"], _note_hit, note) for note in response.get("notes", [])]
    ranked.sort(key=lambda entry: entry[0], reverse=True)
    view: dict[str, Any] = {
        "results": [shape(hit, forms, weights) for _, shape, hit in ranked[:limit]],
        "no_confident_match": bool(response.get("no_confident_match")),
    }
    if response.get("degraded"):
        view["degraded"] = response.get("channel_errors") or True
    coverage_report = response.get("vector_coverage") or {}
    if coverage_report.get("missing_or_incompatible"):
        # Not degraded, but meaning-search saw only part of the memory (a backfill
        # under way, a model change half re-embedded).
        view["vector_coverage"] = {key: coverage_report.get(key) for key in ("eligible", "missing_or_incompatible")}
    if response.get("hint"):
        view["hint"] = response["hint"]
    if view["results"]:
        view["next"] = INDEX_NEXT
    return view


# What a writer may need after a write; the record itself is what it has just sent.
_RECEIPT_KEYS = ("agent", "actor_raw", "observation_id", "fact_id", "project", "task_id", "category")


def write_receipt(stored: dict[str, Any]) -> dict[str, Any]:
    """What `record_event` answers: that it is stored, under which ids, and what the writer should know."""
    receipt: dict[str, Any] = {"chronicle_status": stored.get("chronicle_status"), "id": stored.get("id")}
    receipt |= {key: stored[key] for key in _RECEIPT_KEYS if stored.get(key)}
    if stored.get("visibility") == "raw_only" or (stored.get("memory_guard") or {}).get("visibility") == "raw_only":
        receipt["quarantined"] = (stored.get("memory_guard") or {}).get("reason") or True
    if stored.get("chronicle_error"):
        receipt["error"] = stored["chronicle_error"]
    checkpoint = stored.get("checkpoint") or {}
    if checkpoint and not checkpoint.get("status") and not checkpoint.get("next_steps") and not checkpoint.get("open_questions"):
        receipt["checkpoint_status"] = "active (nothing is left to do in it: if the task is finished, say status completed)"
    lost = [{key: item.get(key) for key in ("path", "status")} for item in stored.get("evidence") or []
            if item.get("status") != "archived"]
    if lost:
        receipt["evidence_not_archived"] = lost
    for key in ("redactions", "dedupe_status", "category_fallback", "compat_ledger_error", "notice", "hint"):
        if stored.get(key):
            receipt[key] = stored[key]
    return receipt


def _bare(item: dict[str, Any]) -> dict[str, Any]:
    return {key: value for key, value in item.items() if value not in (None, [], "", {})}


def task_view(context: dict[str, Any]) -> dict[str, Any]:
    """A task's context without repetition: its checkpoint once, its changes, its own facts.

    The project's facts are in the brief beside it.
    """
    checkpoint = context.get("checkpoint")
    shown = checkpoint["observation_id"] if checkpoint else None
    own = [fact for fact in context["current_facts"] if fact.get("task_id")]
    return _bare({
        **{key: value for key, value in context.items() if key not in ("checkpoint", "changes", "current_facts", "facts_has_more")},
        "checkpoint": _bare({key: value for key, value in checkpoint.items() if key not in ("project", "task_id", "domain")}
                            | {"checkpoint": _bare(checkpoint["checkpoint"])}) if checkpoint else None,
        "changes": [
            _bare({key: value for key, value in change.items()
                   if key not in ("project", "task_id", "domain", "session_id", "evidence")
                   and not (change["observation_id"] == shown and key in ("text", "why"))})
            for change in context["changes"]],
        "current_facts": [_bare({key: fact.get(key) for key in ("id", "slot", "value", "kind", "agent", "recorded_at_utc", "stale")})
                          for fact in own],
        "facts_has_more": context["facts_has_more"] and len(own) == len(context["current_facts"]) or None,
    })


def _visible_event(config, event_id: str) -> dict[str, Any] | None:
    event = fetch_event(config, event_id=event_id)
    if event is None or event["visibility"] == "raw_only":
        return None  # quarantined events stay out of agents' reach
    return event


def _event_item(config, event_id: str) -> dict[str, Any] | None:
    event = _visible_event(config, event_id)
    if event is None:
        return None
    event = {key: value for key, value in event.items() if key not in links.RELATIONS}  # told as links
    return {**event, "id": f"event:{event_id}", "kind": "event", "provenance": event_provenance(config, event_id)}


def _fact_item(config, fact_id: str) -> dict[str, Any] | None:
    """A fact with the event that asserted it; a fact whose event is hidden is hidden too."""
    with open_connection(config) as connection:
        row = connection.execute(
            """SELECT id, slot_key, value_key, fact_text, status, recorded_at_utc, expired_at_utc, attributed_to,
                      (SELECT s.new_fact_id FROM fact_supersessions s WHERE s.old_fact_id = facts.id LIMIT 1) AS replaced_by,
                      """ + ", ".join(FACT_SCOPE) + """
            FROM facts WHERE id = ?""", (fact_id,)).fetchone()
    if row is None:
        return None
    attributes = {key: row[key] for key in FACT_SCOPE}
    event_id = attributes["event_id"]
    event = _visible_event(config, event_id) if event_id else None
    if event is None:
        return None
    return {
        "id": f"fact:{fact_id}", "kind": "fact", "slot": row["slot_key"], "value": row["value_key"],
        "text": row["fact_text"], "agent": row["attributed_to"], "recorded_at_utc": row["recorded_at_utc"],
        "current": row["status"] == "active" and row["expired_at_utc"] is None,
        **({"replaced_by": f"fact:{row['replaced_by']}"} if row["replaced_by"] else {}),
        "attributes": attributes, "event": {**event, "id": f"event:{event_id}"},
    }


def _linked(connection, item: dict[str, Any], trace: str | None, marks: curation.Marks) -> dict[str, Any]:
    """The direct links of a record, or with *trace* the whole chain one way; a fact's are its event's."""
    target = item["event"]["id"] if item["kind"] == "fact" else item["id"]
    if trace is None:
        near = links.around(connection, target, marks)
        return {"links": near} if near else {}
    return {"trace": {"direction": trace} | links.trace(connection, target, trace, marks)}


def get_items(manifest: dict[str, Any], ids: list[str], *, trace: str | None = None) -> dict[str, Any]:
    """Full records for recall ids, in the order asked, each once; ids that name nothing are listed apart.

    Each comes with its direct ``links``; *trace* asks for the chain instead,
    ``why`` to the reasons or ``effect`` to what came of it.
    """
    if trace not in (None, "why", "effect"):
        raise ValueError("trace is why or effect")
    if not ids:
        raise ValueError("ids must name at least one event:, note: or fact: id")
    if len(ids) > MAX_GET_IDS:
        raise ValueError(f"at most {MAX_GET_IDS} ids per call")
    config = config_from_manifest(manifest)
    marks = curation.read_marks(config)
    items: list[dict[str, Any]] = []
    missing: list[str] = []
    seen: set[str] = set()
    for raw in ids:
        kind, separator, identifier = raw.strip().partition(":")
        kind, identifier = (kind.strip().lower(), identifier.strip()) if separator else ("", kind.strip())
        item = None
        if identifier and kind == "note":
            note = read_note(manifest, identifier)
            item = {**note, "id": f"note:{identifier}", "kind": "note"} if note is not None else None
        elif identifier and kind in ("event", ""):
            item = _event_item(config, identifier)
            if item is None and not kind:
                item = _fact_item(config, identifier)
        elif identifier and kind == "fact":
            item = _fact_item(config, identifier)
        if item is None:
            missing.append(raw)
        elif item["id"] not in seen:  # the same record under two spellings comes back once
            seen.add(item["id"])
            labels = marks.labels(item["id"])
            if item["kind"] == "fact":  # marked through the event that asserted it: stale with it
                item["event"] = item["event"] | marks.labels(item["event"]["id"])
                labels = {key: value for key, value in item["event"].items() if key == "stale"}
            items.append(item | labels)
    from .waiting import standing  # noqa: PLC0415 - it reads the memory this module shows

    with open_connection(config) as connection:
        items = [item | standing(item, marks) | _linked(connection, item, trace, marks) for item in items]
    return {"items": items, "missing": missing}
