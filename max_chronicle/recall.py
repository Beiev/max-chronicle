"""Scoped hybrid recall: words and meaning on one scale. Recent activity alone is never evidence."""

from __future__ import annotations

import math
import os
import sqlite3
import struct
from typing import Any
from zoneinfo import ZoneInfo

from . import curation
from .lexical import query_forms
from .notes import recall_notes
from .ranking import WORD_CANDIDATES, is_confident, judge
from .store import (
    _parse_iso,
    config_from_manifest,
    event_texts,
    fetch_event,
    recall_candidates,
)

ENV_MIN_SIMILARITY = "CHRONICLE_VECTOR_MIN_SIMILARITY"
ENV_CONFIDENT_SIMILARITY = "CHRONICLE_VECTOR_CONFIDENT_SIMILARITY"
NO_CONFIDENT_MATCH_HINT = (
    "No result is a strong match: treat these as leads. A weak or empty result does not prove the memory is absent."
)


def _similarity_setting(name: str, default: float | None) -> float | None:
    """A cosine setting from the environment, or the profile's default."""
    raw = os.environ.get(name, "").strip()
    if not raw:
        return default
    value = float(raw)
    if not math.isfinite(value) or not 0 <= value <= 1:
        raise ValueError(f"{name} must be between 0 and 1")
    return value


def query_memory(
    manifest: dict[str, Any],
    *,
    query: str,
    domain: str | None = None,
    limit: int = 10,
    project: str | None = None,
    task_id: str | None = None,
    include_notes: bool = True,
    wait_for_backend: bool = True,
) -> dict[str, Any]:
    """Rank what the memory holds on *query* by words and meaning; recency only breaks ties.

    Events come back in ``results`` and, with ``include_notes``, indexed notes
    (FR-10) in ``notes``, the best section of each. Both carry a ``score`` on
    one scale (``ranking``), so a caller may merge them. Notes have no task or
    domain; in a project scope the shared ones stay eligible.

    A record comes in by holding a third of the query, rare words counting for
    more, or by a cosine above the active embedding profile's floor (or
    CHRONICLE_VECTOR_MIN_SIMILARITY). The response says ``no_confident_match``
    unless a hit's words and meaning together are strong evidence (FR-2).

    A memory the operator marked stale in the Atlas still comes back, marked
    ``stale`` and with its relevance weighed down, and so does one that a newer
    record replaces, with ``replaced_by``; one they pinned is marked ``pinned``.

    The query's vector may wait QUERY_WAIT_S for Ollama to start and load the
    model. A caller that holds the write slot passes ``wait_for_backend=False``:
    it waits DOCUMENT_TIMEOUT_S at most and never starts Ollama.
    """
    from .embeddings import (
        DOCUMENT_TIMEOUT_S,
        QUERY_WAIT_S,
        EmbedderSettings,
        active_profile,
        embed_query,
        embedder_settings,
        similarity_scorer,
        unpack_vector,
    )
    from .memory import event_provenance

    if not isinstance(query, str) or not query.strip():
        raise ValueError("query must be a non-empty string")
    if isinstance(limit, bool) or not 1 <= limit <= 100:
        raise ValueError("limit must be between 1 and 100")
    if task_id and not project:
        raise ValueError("task_id requires project")
    profile = active_profile()
    threshold = _similarity_setting(ENV_MIN_SIMILARITY, profile.min_similarity)
    confident_floor = _similarity_setting(ENV_CONFIDENT_SIMILARITY, profile.confident_similarity)
    config = config_from_manifest(manifest)
    scope = dict(domain=domain, project=project, task_id=task_id)
    marks = curation.read_marks(config)
    forms = query_forms(query)
    errors: dict[str, str] = {}
    try:
        pool = recall_candidates(config, forms=forms, limit=WORD_CANDIDATES, model_key=profile.key, **scope)
    except sqlite3.OperationalError as exc:  # a broken full-text index: meaning still answers
        errors["fts"] = f"{type(exc).__name__}: {exc}"
        pool = recall_candidates(config, forms=[], limit=0, model_key=profile.key, **scope)

    compatible = [key for key, row in pool.vectors.items()
                  if row["vector"] is not None and len(row["vector"]) == row["dim"] * 4]
    similarities: dict[str, float] = {}
    vector_available = False
    usable_query_vec: list[float] | None = None
    try:
        query_vec = (embed_query(query, settings=embedder_settings(manifest), wait_s=QUERY_WAIT_S)
                     if wait_for_backend else
                     embed_query(query, settings=EmbedderSettings(), wait_s=DOCUMENT_TIMEOUT_S))
        if query_vec is None:
            errors["vector"] = "embedding_backend_unavailable"
        elif not all(math.isfinite(x) for x in query_vec) or not any(query_vec):
            errors["vector"] = "invalid_query_embedding"
        else:
            usable_query_vec = query_vec
            # A vector of another dimension (the model behind the key changed)
            # is incompatible: coverage counts it and embed-backfill replaces it.
            compatible = [key for key in compatible if pool.vectors[key]["dim"] == len(query_vec)]
            if pool.vectors and not compatible:
                # No usable index yet (run embed-backfill). A partial index
                # still ranks what it holds, and coverage discloses the rest.
                errors["vector"] = "embedding_index_empty"
            vector_available = bool(compatible)
            score = similarity_scorer(query_vec)
            for key in compatible:
                try:
                    vec = unpack_vector(pool.vectors[key]["vector"])
                    if not any(vec):
                        raise ValueError("zero vector")
                    similarities[key] = score(vec)
                except (ValueError, TypeError) as exc:
                    errors["vector"] = f"invalid_stored_embedding: {exc}"
    except Exception as exc:
        errors["vector"] = f"{type(exc).__name__}: {exc}"
    vector_coverage = {
        "model_key": profile.key,
        "eligible": len(pool.vectors),
        "compatible": len(compatible),
        "missing_or_incompatible": len(pool.vectors) - len(compatible),
    }

    def words_of(key: str) -> tuple[str | None, ...]:
        said = pool.texts[key]
        return (said["text"], said["why"], said["checkpoint"],
                *(f"{fact['slot']} {fact['value']}" for fact in said["facts"]))

    hits = judge(
        forms=forms, frequencies=pool.frequencies, total=pool.total,
        times={key: row["occurred_at_utc"] for key, row in pool.vectors.items()},
        word_scores=pool.word_scores, text_of=words_of, similarities=similarities, floor=threshold,
        weight_of=lambda key: curation.STALE_WEIGHT if marks.outdated(f"event:{key}") else 1.0,
        meaning_known=usable_query_vec is not None,
    )[:limit]
    # Best evidence first is not the ranking: an outdated record weighs less there, and is no less evidence.
    confident = any(is_confident(hit, floor=confident_floor) for hit in hits)
    said = {**event_texts(config, [hit.key for hit in hits if hit.key not in pool.texts]), **pool.texts}
    zone = ZoneInfo(manifest.get("settings", {}).get("timezone", "UTC"))
    results = []
    for hit in hits:
        event = fetch_event(config, event_id=hit.key)
        if event is None:
            continue
        occurred = event.get("recorded_at") or ""
        results.append(
            {
                "event_id": hit.key,
                "text": event["text"],
                "why": event.get("why"),
                "checkpoint": said[hit.key]["checkpoint"] if hit.key in said else "",
                "facts": said[hit.key]["facts"] if hit.key in said else [],
                "category": event.get("category"),
                "project": event.get("project"),
                "domain": event.get("domain"),
                "agent": event.get("agent"),
                "task_id": event.get("task_id"),
                "source_files": event.get("source_files", []),
                "occurred_at_utc": occurred,
                "occurred_at_local": _parse_iso(occurred).astimezone(zone).isoformat(timespec="seconds"),
                "score": round(hit.score, 6),
                "channels": hit.channels(),
                "provenance": event_provenance(config, hit.key),
                **marks.labels(f"event:{hit.key}"),
            }
        )
    channels = (["fts"] if pool.word_scores else []) + (["vector"] if vector_available else [])
    notes: list[dict[str, Any]] = []
    if include_notes:
        try:
            found = recall_notes(config, forms=forms, project=project, query_vector=usable_query_vec,
                                 threshold=threshold, confident_floor=confident_floor, limit=limit)
            notes = found["notes"]
            channels += found["channels"]
            confident = confident or found["confident"]
        except (sqlite3.Error, ValueError, struct.error) as exc:  # the notes channel never breaks event recall
            errors["notes"] = f"{type(exc).__name__}: {exc}"
    response = {
        "query": query,
        **scope,
        "results": results,
        **({"notes": notes} if include_notes else {}),
        "no_confident_match": not confident,
        "channels_used": channels,
        "degraded": bool(errors),
        "channel_errors": errors,
        "vector_coverage": vector_coverage,
        "similarity_floors": {"min": threshold, "confident": confident_floor},
    }
    if not confident:
        response["hint"] = NO_CONFIDENT_MATCH_HINT
    return response
