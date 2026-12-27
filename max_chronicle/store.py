from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass, replace
from datetime import datetime, timedelta, timezone
import hashlib
import json
import os
from pathlib import Path
import mimetypes
import sqlite3
import tempfile
import uuid
from typing import Any
from zoneinfo import ZoneInfo

from .config import (
    ENV_CHRONICLE_AUTO_MIGRATE,
    ChronicleConfig,
    default_config,
    ensure_runtime_dirs,
    feature_enabled,
)
from .db import (
    APPLICATION_ID,
    SchemaMigrationRequired,
    SchemaPreparation,
    check_schema_policy,
    connect,
    ensure_schema,
    read_schema_state,
    schema_target_version,
    utc_now,
)
from .identity import Registry
from .lexical import Term, any_query, query_terms, strict_query
from .links import RELATIONS
from .redaction import redact


POINTER_ONLY_STORAGE_PREFIX = "pointer://"
STORED_NAME_MAX_BYTES = 230  # of an archived file name; its temp file adds about 15
STORED_EXTENSION_MAX_BYTES = 16  # a longer "extension" is part of the name
DEFAULT_STALE_RUN_TTL_HOURS = 6
STALE_RUN_STATUS = "stale_failed"

# Per-process cache of each migrations directory's target version. Every
# connection still confirms its database is current with one PRAGMA, so a
# file swapped underneath a long-lived process (a restore, another checkout)
# is caught on its next connection instead of being trusted from memory.
_TARGET_VERSIONS: dict[Path, int] = {}


def reset_migration_cache() -> None:
    _TARGET_VERSIONS.clear()


def target_schema_version(config: ChronicleConfig) -> int:
    target = _TARGET_VERSIONS.get(config.migrations_dir)
    if target is None:
        target = schema_target_version(config)
        _TARGET_VERSIONS[config.migrations_dir] = target
    return target


def config_from_manifest(manifest: dict[str, Any]) -> ChronicleConfig:
    paths = manifest.get("paths", {})
    artifact_settings = manifest.get("artifacts", {})
    db_value = paths.get("chronicle_db")
    db_path = Path(db_value).expanduser() if db_value else None
    status_root = Path(paths["status_root"]).expanduser() if paths.get("status_root") else None
    config = default_config(db_path, status_root=status_root)
    settings = manifest.get("settings", {})
    timezone_name = settings.get("timezone") or config.timezone
    operator_label = str(settings.get("operator") or config.operator_label)
    artifact_dir = paths.get("chronicle_artifact_dir")
    configured_extensions = artifact_settings.get("allowed_extensions") or config.artifact_allowed_extensions
    normalized_extensions = tuple(
        sorted(
            {
                str(item).strip().casefold().lstrip(".")
                for item in configured_extensions
                if str(item).strip()
            }
        )
    ) or config.artifact_allowed_extensions
    max_copy_size_mb = artifact_settings.get("max_copy_size_mb")
    artifact_max_copy_bytes = config.artifact_max_copy_bytes
    if max_copy_size_mb is not None:
        artifact_max_copy_bytes = max(0, int(float(max_copy_size_mb) * 1024 * 1024))

    if (
        timezone_name != config.timezone
        or artifact_dir
        or artifact_max_copy_bytes != config.artifact_max_copy_bytes
        or normalized_extensions != config.artifact_allowed_extensions
        or artifact_settings.get("pointer_only_enabled") is not None
        or artifact_settings.get("pointer_only_disallowed") is not None
        or artifact_settings.get("follow_symlinks") is not None
        or operator_label != config.operator_label
    ):
        config = replace(
            config,
            timezone=timezone_name,
            artifact_dir=Path(artifact_dir).expanduser() if artifact_dir else config.artifact_dir,
            artifact_max_copy_bytes=artifact_max_copy_bytes,
            artifact_allowed_extensions=normalized_extensions,
            artifact_pointer_only_enabled=bool(
                artifact_settings.get(
                    "pointer_only_enabled",
                    artifact_settings.get("pointer_only_disallowed", config.artifact_pointer_only_enabled),
                )
            ),
            artifact_follow_symlinks=bool(
                artifact_settings.get("follow_symlinks", config.artifact_follow_symlinks)
            ),
            operator_label=operator_label,
        )
    return replace(config, identities=Registry.from_manifest(manifest))


_READ_ONLY_PROCESS = False


def set_read_only_process(enabled: bool) -> None:
    """Open every later connection of this process read-only (a read-only server).

    Such a process never creates, initialises, upgrades, or writes a database:
    a missing or outdated one is an error, and a write raises.
    """
    global _READ_ONLY_PROCESS
    _READ_ONLY_PROCESS = enabled


_SCHEMA_PROBE = (
    "SELECT user_version, application_id, EXISTS ("
    "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'schema_migrations'"
    ") FROM pragma_user_version, pragma_application_id"
)


@contextmanager
def open_connection(config: ChronicleConfig) -> Iterator[sqlite3.Connection]:
    # Yields a scoped connection and closes it on exit. sqlite3.Connection's own
    # `__exit__` only commits/rollbacks — without this wrapper, `with open_connection(...)`
    # leaked ~10MB of page cache + prepared statements per call, compounding inside
    # the long-lived MCP daemon. Callers still wrap in `with connection:` for a txn.
    if _READ_ONLY_PROCESS:
        if not config.db_path.exists():
            raise SchemaMigrationRequired(
                f"No database at {config.db_path}; a read-only server never creates one."
            )
        connection = connect(config.db_path, read_only=True)
    else:
        ensure_runtime_dirs(config)
        connection = connect(config.db_path)
    try:
        current, application_id, has_history_table = connection.execute(_SCHEMA_PROBE).fetchone()
        current_schema = (
            current == target_schema_version(config)
            and application_id in (0, APPLICATION_ID)
            and has_history_table
            # An empty history is no history: any file can hold such a table.
            and connection.execute("SELECT EXISTS (SELECT 1 FROM schema_migrations)").fetchone()[0]
        )
        if not current_schema:
            if _READ_ONLY_PROCESS:
                check_schema_policy(
                    read_schema_state(connection, config), config, allow_upgrade=False, allow_init=False
                )
            else:
                # A new database initialises here; anything else that is not
                # current raises unless CHRONICLE_AUTO_MIGRATE opts back in.
                ensure_schema(
                    connection,
                    config,
                    allow_upgrade=feature_enabled(ENV_CHRONICLE_AUTO_MIGRATE, default=False),
                )
        yield connection
    finally:
        connection.close()


def prepare_database(
    config: ChronicleConfig,
    *,
    allow_upgrade: bool,
    read_only: bool = False,
) -> SchemaPreparation:
    """Check, initialise or upgrade the schema up front (server start).

    Upgrading an existing database takes an online backup first. A read-only
    caller never creates or changes a database: a missing, empty or outdated
    one is an error it reports instead of quietly serving an empty store.
    """
    if read_only:
        if not config.db_path.exists():
            raise SchemaMigrationRequired(
                f"No database at {config.db_path}; a read-only server never creates one. "
                "Run `chronicle migrate` first."
            )
        connection = connect(config.db_path, read_only=True)
        try:
            state = read_schema_state(connection, config)
        finally:
            connection.close()
        check_schema_policy(state, config, allow_upgrade=False, allow_init=False)
        return SchemaPreparation(state_before=state, applied=(), backup_path=None)
    ensure_runtime_dirs(config)
    connection = connect(config.db_path)
    try:
        return ensure_schema(connection, config, allow_upgrade=allow_upgrade)
    finally:
        connection.close()


@contextmanager
def write_transaction(config: ChronicleConfig) -> Iterator[sqlite3.Connection]:
    """Scoped connection holding a BEGIN IMMEDIATE write transaction.

    Python's implicit deferred BEGIN upgrades a read lock to a write lock
    lazily; under a concurrent writer that upgrade fails with SQLITE_BUSY
    *immediately* (SQLite skips the busy handler to avoid a WAL upgrade
    deadlock), so busy_timeout never applies. Taking the write lock up front
    makes writers queue politely instead of failing.
    """
    with open_connection(config) as connection:
        connection.execute("BEGIN IMMEDIATE")
        try:
            yield connection
        except BaseException:
            connection.rollback()
            raise
        else:
            connection.commit()


def chronicle_db_exists(config: ChronicleConfig) -> bool:
    return config.db_path.exists()


def _json(data: object) -> str:
    return json.dumps(data, ensure_ascii=False, sort_keys=True)


def _load_json(value: str | None) -> dict[str, Any]:
    if not value:
        return {}
    return json.loads(value)


def _parse_iso(value: str) -> datetime:
    normalized = value.replace("Z", "+00:00")
    parsed = datetime.fromisoformat(normalized)
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def _utc_iso(value: datetime) -> str:
    return value.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _stale_ttl_delta(ttl_hours: float | int) -> timedelta:
    ttl = float(ttl_hours)
    if ttl <= 0:
        raise ValueError("stale run TTL must be greater than 0 hours")
    return timedelta(hours=ttl)


def _is_stale_run(started_at_utc: str | None, *, now: datetime, ttl_hours: float | int) -> bool:
    if not started_at_utc:
        return True
    try:
        started = _parse_iso(started_at_utc)
    except (TypeError, ValueError):
        return True
    return now - started > _stale_ttl_delta(ttl_hours)


def _run_age_hours(started_at_utc: str | None, *, now: datetime) -> float | None:
    if not started_at_utc:
        return None
    try:
        started = _parse_iso(started_at_utc)
    except (TypeError, ValueError):
        return None
    return round((now - started).total_seconds() / 3600, 3)


def _merge_stale_run_note(
    raw_json: str | None,
    *,
    reason: str,
    marked_at_utc: str,
    ttl_hours: float | int,
    started_at_utc: str | None,
    original_run_key: str | None,
) -> dict[str, Any]:
    payload = _load_json(raw_json)
    if not isinstance(payload, dict):
        payload = {"previous_payload": payload}
    payload["stale_run_recovery"] = {
        "status": STALE_RUN_STATUS,
        "reason": reason,
        "marked_at_utc": marked_at_utc,
        "ttl_hours": ttl_hours,
        "started_at_utc": started_at_utc,
        "original_run_key": original_run_key,
    }
    return payload


def _retired_stale_run_key(run_key: str, run_id: str) -> str:
    return f"{run_key}:stale:{run_id}"


def _retire_stale_automation_run(
    connection: sqlite3.Connection,
    row: sqlite3.Row,
    *,
    marked_at_utc: str,
    ttl_hours: float | int,
    reason: str,
    move_run_key: bool,
) -> None:
    details = _merge_stale_run_note(
        row["details_json"],
        reason=reason,
        marked_at_utc=marked_at_utc,
        ttl_hours=ttl_hours,
        started_at_utc=row["started_at_utc"],
        original_run_key=row["run_key"],
    )
    run_key = _retired_stale_run_key(row["run_key"], row["id"]) if move_run_key and row["run_key"] else row["run_key"]
    connection.execute(
        """
        UPDATE automation_runs
        SET status = ?,
            finished_at_utc = ?,
            run_key = ?,
            details_json = ?
        WHERE id = ?
        """,
        (STALE_RUN_STATUS, marked_at_utc, run_key, _json(details), row["id"]),
    )


def _retire_stale_curation_run(
    connection: sqlite3.Connection,
    row: sqlite3.Row,
    *,
    marked_at_utc: str,
    ttl_hours: float | int,
    reason: str,
    move_run_key: bool,
) -> None:
    payload = _merge_stale_run_note(
        row["payload_json"],
        reason=reason,
        marked_at_utc=marked_at_utc,
        ttl_hours=ttl_hours,
        started_at_utc=row["started_at_utc"],
        original_run_key=row["run_key"],
    )
    run_key = _retired_stale_run_key(row["run_key"], row["id"]) if move_run_key else row["run_key"]
    connection.execute(
        """
        UPDATE curation_runs
        SET status = ?,
            finished_at_utc = ?,
            run_key = ?,
            payload_json = ?,
            notes = ?
        WHERE id = ?
        """,
        (STALE_RUN_STATUS, marked_at_utc, run_key, _json(payload), reason, row["id"]),
    )


def _supersede_curation_run(connection: sqlite3.Connection, row: sqlite3.Row, *, marked_at_utc: str) -> None:
    """Keep a finished run as history and free its run_key for a regeneration."""
    payload = _load_json(row["payload_json"])
    payload["superseded"] = {"at_utc": marked_at_utc, "original_run_key": row["run_key"]}
    connection.execute(
        "UPDATE curation_runs SET run_key = ?, payload_json = ? WHERE id = ?",
        (f"{row['run_key']}:superseded:{row['id']}", _json(payload), row["id"]),
    )


def to_local_iso(timestamp: str, timezone_name: str) -> str:
    local_tz = ZoneInfo(timezone_name)
    return _parse_iso(timestamp).astimezone(local_tz).isoformat(timespec="seconds")


def parse_when(value: str, timezone_name: str) -> datetime:
    normalized = value.strip().replace("Z", "+00:00")
    dt = datetime.fromisoformat(normalized)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=ZoneInfo(timezone_name))
    return dt.astimezone(timezone.utc)


def _slugify(value: str) -> str:
    slug = value.strip().casefold()
    cleaned = []
    for char in slug:
        if char.isalnum():
            cleaned.append(char)
            continue
        if char in {" ", "_", "-", "/"}:
            cleaned.append("-")
    normalized = "".join(cleaned).strip("-")
    while "--" in normalized:
        normalized = normalized.replace("--", "-")
    return normalized or "unknown"


def _entity_name(slug: str) -> str:
    return slug.replace("-", " ").title()


def _project_from_entity_id(entity_id: str | None) -> str | None:
    if not entity_id or not entity_id.startswith("project:"):
        return None
    return entity_id.split(":", 1)[1]


def _ensure_entity(
    connection: sqlite3.Connection,
    entity_type: str,
    slug_or_name: str | None,
    recorded_at_utc: str,
    *,
    name: str | None = None,
    status: str = "active",
    summary: str | None = None,
    tags: list[str] | None = None,
    metadata: dict[str, Any] | None = None,
) -> tuple[str | None, str | None]:
    if not slug_or_name:
        return None, None

    slug = _slugify(slug_or_name)
    entity_id = f"{entity_type}:{slug}"
    connection.execute(
        """
        INSERT INTO entities(
            id,
            entity_type,
            slug,
            name,
            status,
            summary,
            tags_json,
            metadata_json,
            created_at_utc,
            updated_at_utc
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(id) DO UPDATE SET
            name = excluded.name,
            status = excluded.status,
            summary = COALESCE(excluded.summary, entities.summary),
            tags_json = COALESCE(excluded.tags_json, entities.tags_json),
            metadata_json = COALESCE(excluded.metadata_json, entities.metadata_json),
            updated_at_utc = excluded.updated_at_utc
        """,
        (
            entity_id,
            entity_type,
            slug,
            name or _entity_name(slug),
            status,
            summary,
            _json(tags or [slug]),
            _json(metadata or {"source": slug_or_name}),
            recorded_at_utc,
            recorded_at_utc,
        ),
    )
    return entity_id, entity_type


def ensure_entity(
    config: ChronicleConfig,
    *,
    entity_type: str,
    slug_or_name: str,
    recorded_at_utc: str | None = None,
    name: str | None = None,
    status: str = "active",
    summary: str | None = None,
    tags: list[str] | None = None,
    metadata: dict[str, Any] | None = None,
) -> tuple[str, str]:
    resolved_at = recorded_at_utc or utc_now()
    with open_connection(config) as connection, connection:
        entity_id, resolved_type = _ensure_entity(
            connection,
            entity_type,
            slug_or_name,
            resolved_at,
            name=name,
            status=status,
            summary=summary,
            tags=tags,
            metadata=metadata,
        )
    if not entity_id or not resolved_type:
        raise ValueError("Failed to upsert entity")
    return entity_id, resolved_type


def _normalized_entity_row_to_entry(row: sqlite3.Row) -> dict[str, Any]:
    return {
        "id": row["id"],
        "entity_type": row["entity_type"],
        "canonical_key": row["canonical_key"],
        "canonical_name": row["canonical_name"],
        "aliases": json.loads(row["aliases_json"]),
        "source_refs": json.loads(row["source_refs_json"]),
        "status": row["status"],
        "metadata": _load_json(row["metadata_json"]),
        "created_at_utc": row["created_at_utc"],
        "updated_at_utc": row["updated_at_utc"],
    }


def upsert_normalized_entity(
    config: ChronicleConfig,
    *,
    entity_type: str,
    canonical_key: str,
    canonical_name: str,
    aliases: list[str],
    source_refs: list[dict[str, Any]],
    status: str = "active",
    metadata: dict[str, Any] | None = None,
    replace_existing: bool = False,
) -> dict[str, Any]:
    resolved_aliases = sorted({item.strip() for item in aliases if item and item.strip()}, key=str.casefold)
    if not resolved_aliases:
        resolved_aliases = [canonical_name]
    entity_id = f"{entity_type}:{canonical_key}"
    now = utc_now()
    with open_connection(config) as connection, connection:
        existing = connection.execute(
            """
            SELECT aliases_json, source_refs_json, metadata_json
            FROM normalized_entities
            WHERE entity_type = ? AND canonical_key = ?
            LIMIT 1
            """,
            (entity_type, canonical_key),
        ).fetchone()
        if existing:
            merged_metadata = _load_json(existing["metadata_json"])
            if metadata:
                merged_metadata.update(metadata)
            metadata = merged_metadata
            if not replace_existing:
                resolved_aliases = sorted(
                    {
                        *resolved_aliases,
                        *json.loads(existing["aliases_json"]),
                    },
                    key=str.casefold,
                )
                existing_refs = json.loads(existing["source_refs_json"])
                source_refs = existing_refs + [item for item in source_refs if item not in existing_refs]
        connection.execute(
            """
            INSERT INTO normalized_entities(
                id,
                entity_type,
                canonical_key,
                canonical_name,
                aliases_json,
                source_refs_json,
                status,
                metadata_json,
                created_at_utc,
                updated_at_utc
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(entity_type, canonical_key) DO UPDATE SET
                canonical_name = excluded.canonical_name,
                aliases_json = excluded.aliases_json,
                source_refs_json = excluded.source_refs_json,
                status = excluded.status,
                metadata_json = COALESCE(excluded.metadata_json, normalized_entities.metadata_json),
                updated_at_utc = excluded.updated_at_utc
            """,
            (
                entity_id,
                entity_type,
                canonical_key,
                canonical_name,
                _json(resolved_aliases),
                _json(source_refs),
                status,
                _json(metadata) if metadata else None,
                now,
                now,
            ),
        )
        row = connection.execute(
            """
            SELECT *
            FROM normalized_entities
            WHERE entity_type = ? AND canonical_key = ?
            LIMIT 1
            """,
            (entity_type, canonical_key),
        ).fetchone()
    return _normalized_entity_row_to_entry(row)


def fetch_normalized_entities(
    config: ChronicleConfig,
    *,
    entity_type: str | None = None,
    status: str | None = "active",
    limit: int = 200,
) -> list[dict[str, Any]]:
    with open_connection(config) as connection:
        rows = connection.execute(
            """
            SELECT *
            FROM normalized_entities
            WHERE (? IS NULL OR entity_type = ?)
              AND (? IS NULL OR status = ?)
            ORDER BY updated_at_utc DESC, canonical_name ASC
            LIMIT ?
            """,
            (entity_type, entity_type, status, status, limit),
        ).fetchall()
    return [_normalized_entity_row_to_entry(row) for row in rows]


def mark_missing_normalized_entities_inactive(
    config: ChronicleConfig,
    *,
    active_entity_ids: list[str],
) -> int:
    now = utc_now()
    with open_connection(config) as connection, connection:
        if active_entity_ids:
            placeholders = ", ".join("?" for _ in active_entity_ids)
            cursor = connection.execute(
                f"""
                UPDATE normalized_entities
                SET status = 'inactive',
                    updated_at_utc = ?
                WHERE status != 'inactive'
                  AND id NOT IN ({placeholders})
                """,
                (now, *active_entity_ids),
            )
        else:
            cursor = connection.execute(
                """
                UPDATE normalized_entities
                SET status = 'inactive',
                    updated_at_utc = ?
                WHERE status != 'inactive'
                """,
                (now,),
            )
    return int(cursor.rowcount or 0)


def fetch_event(
    config: ChronicleConfig,
    *,
    event_id: str,
    connection: sqlite3.Connection | None = None,
) -> dict[str, Any] | None:
    sql = """
            SELECT
                e.id,
                e.occurred_at_utc,
                e.actor,
                e.category,
                e.entity_id,
                e.text,
                e.why,
                e.domain,
                e.project,
                e.task_id,
                e.visibility,
                e.payload_json
            FROM events AS e
            WHERE e.id = ?
            LIMIT 1
    """
    if connection is not None:
        row = connection.execute(sql, (event_id,)).fetchone()
    else:
        with open_connection(config) as new_conn:
            row = new_conn.execute(sql, (event_id,)).fetchone()
    if not row:
        return None
    return _event_row_to_entry(row)


def _ensure_project_entity(
    connection: sqlite3.Connection,
    project: str | None,
    recorded_at_utc: str,
) -> tuple[str | None, str | None]:
    return _ensure_entity(
        connection,
        "project",
        project,
        recorded_at_utc,
        metadata={"project_key": project} if project else None,
    )


def snapshot_summary(snapshot: dict[str, Any]) -> str:
    lines: list[str] = []
    label = snapshot.get("title") or snapshot.get("label")
    if label:
        lines.append(f"title={label}")

    domain = snapshot.get("domain")
    if domain:
        lines.append(f"domain={domain}")

    portfolio = snapshot.get("portfolio_assets") or {}
    if portfolio:
        lines.append(
            "portfolio_missing="
            f"{portfolio.get('missing_assets_total', 'unknown')}"
        )
        lines.append(
            "portfolio_og_needed="
            f"{portfolio.get('og_images_needed', 'unknown')}"
        )


    if snapshot.get("focus"):
        lines.append(f"focus={snapshot['focus']}")

    return " | ".join(lines)


def _normalize_event_visibility(visibility: str | None) -> str:
    normalized = str(visibility or "default").strip().casefold()
    if normalized not in {"default", "raw"}:
        raise ValueError(f"Unsupported visibility: {visibility}")
    return normalized


def quarantined_event_ids(config: ChronicleConfig) -> set[str]:
    """The ids of every quarantined event, for copies of events kept outside the database."""
    with open_connection(config) as connection:
        return {row[0] for row in connection.execute("SELECT id FROM events WHERE visibility = 'raw_only'")}


def guard_visibility(memory_guard: Any) -> str:
    """The visibility column a memory guard sets: raw_only hides the row outside raw reads."""
    visibility = memory_guard.get("visibility") if isinstance(memory_guard, dict) else None
    return "raw_only" if visibility == "raw_only" else "default"


# Event keys of the Mem0 mirror, removed in 0.26 (migration 0018). An old client
# may still send them; no event keeps them.
RETIRED_EVENT_KEYS = frozenset({"mem0_status", "mem0_error", "mem0_raw", "mem0_synced_at"})
# And of a snapshot (migrations 0017 and 0018): a legacy import may still carry them.
RETIRED_SNAPSHOT_KEYS = frozenset({"mem0_dump", "mem0_snapshot_hits"})


def _event_payload(entry: dict[str, Any]) -> dict[str, Any]:
    payload = {key: value for key, value in entry.items() if key not in RETIRED_EVENT_KEYS}
    payload.setdefault("recorded_at", utc_now())
    return payload


def _file_sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _bytes_sha256(content: bytes) -> str:
    digest = hashlib.sha256()
    digest.update(content)
    return digest.hexdigest()


def _atomic_write_bytes(path: Path, content: bytes, *, mode: int | None = None) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temp_name: str | None = None
    try:
        with tempfile.NamedTemporaryFile("wb", dir=path.parent, prefix=f".{path.name}.", suffix=".tmp", delete=False) as handle:
            temp_name = handle.name
            handle.write(content)
            handle.flush()
            os.fsync(handle.fileno())
        temp_path = Path(temp_name)
        if mode is not None:
            temp_path.chmod(mode)
        os.replace(temp_path, path)
    except Exception:
        if temp_name is not None:
            Path(temp_name).unlink(missing_ok=True)
        raise


def _atomic_write_text(path: Path, content: str, *, encoding: str = "utf-8", mode: int | None = None) -> None:
    _atomic_write_bytes(path, content.encode(encoding), mode=mode)


def _path_matches_sha256(path: Path, expected_sha256: str) -> bool:
    return path.exists() and path.is_file() and _file_sha256(path) == expected_sha256


def _ensure_bytes_at_path(path: Path, content: bytes, *, sha256: str) -> None:
    if _path_matches_sha256(path, sha256):
        return
    _atomic_write_bytes(path, content)


def _stored_name(prefix: str, source_name: str) -> str:
    """``prefix-source_name``, shortened to fit a file name with its temp suffix.

    File names are limited to 255 bytes, and the atomic write adds about 15; a
    long source name keeps its start and its extension.
    """
    budget = STORED_NAME_MAX_BYTES - len(prefix.encode("utf-8")) - 1
    encoded = source_name.encode("utf-8")
    if len(encoded) <= budget:
        return f"{prefix}-{source_name}"
    extension = Path(source_name).suffix.encode("utf-8")
    extension = extension if len(extension) <= STORED_EXTENSION_MAX_BYTES else b""
    head = encoded[: budget - len(extension)].decode("utf-8", errors="ignore")
    return f"{prefix}-{head}{extension.decode('utf-8')}"


def _archive_source(
    source_path: Path,
    *,
    artifact_type: str,
    source_sha256: str,
    artifact_dir: Path,
    metadata: dict[str, Any],
) -> tuple[Path, str]:
    """Copy a source into the content-addressed store, redacting likely secrets.

    A UTF-8 text file holding a likely secret is archived as a redacted copy
    under its own hash; ``metadata`` records the source hash and what was
    redacted. Binary files and clean text are archived byte for byte. Either
    way the bytes inspected are the bytes stored: the file is read once.
    """
    raw = source_path.read_bytes()
    if hashlib.sha256(raw).hexdigest() != source_sha256:
        raise RuntimeError(f"Artifact source changed while copying: {source_path}")
    try:
        redaction = redact(raw.decode("utf-8"))
    except UnicodeDecodeError:
        redaction = None
    content = raw if redaction is None or not redaction.count else redaction.text.encode("utf-8")
    sha256 = hashlib.sha256(content).hexdigest()
    # Different files can redact to the same bytes; naming a redacted copy after
    # its source as well keeps each source's row, path, and hash apart.
    prefix = sha256 if content is raw else f"{sha256}-{source_sha256[:16]}"
    storage_path = artifact_dir / artifact_type / sha256[:2] / sha256[2:4] / _stored_name(prefix, source_path.name)
    _ensure_bytes_at_path(storage_path, content, sha256=sha256)
    if content is not raw:
        metadata["source_sha256"] = source_sha256
        metadata["redactions"] = dict(redaction.counts)
    return storage_path, sha256


def _artifact_extension(path: Path) -> str:
    return path.suffix.casefold().lstrip(".")


def _pointer_storage_path(artifact_type: str, sha256: str, source_name: str) -> str:
    return f"{POINTER_ONLY_STORAGE_PREFIX}{artifact_type}/{sha256}/{source_name}"


def _artifact_decision(
    config: ChronicleConfig,
    *,
    source_path: Path,
    source_size: int,
) -> tuple[str, str | None]:
    if source_path.is_symlink() and not config.artifact_follow_symlinks:
        return "pointer_only" if config.artifact_pointer_only_enabled else "skip", "symlink_rejected"
    if source_size > config.artifact_max_copy_bytes:
        return "pointer_only" if config.artifact_pointer_only_enabled else "skip", "size_limit_exceeded"
    if _artifact_extension(source_path) not in config.artifact_allowed_extensions:
        return "pointer_only" if config.artifact_pointer_only_enabled else "skip", "extension_not_allowed"
    return "copy", None


def _store_artifact_record(
    connection: sqlite3.Connection,
    *,
    artifact_id: str,
    artifact_type: str,
    sha256: str,
    storage_path: str,
    source_path: str | None,
    mime_type: str | None,
    observed_at: str,
    resolved_entity_id: str | None,
    artifact_metadata: dict[str, Any],
) -> sqlite3.Row:
    return connection.execute(
        """
        INSERT INTO artifacts(
            id,
            artifact_type,
            sha256,
            storage_path,
            source_path,
            mime_type,
            observed_at_utc,
            entity_id,
            metadata_json
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(sha256, storage_path) DO UPDATE SET
            observed_at_utc = excluded.observed_at_utc,
            entity_id = COALESCE(excluded.entity_id, artifacts.entity_id),
            metadata_json = COALESCE(excluded.metadata_json, artifacts.metadata_json)
        RETURNING id, artifact_type, sha256, storage_path, source_path, entity_id
        """,
        (
            artifact_id,
            artifact_type,
            sha256,
            storage_path,
            source_path,
            mime_type,
            observed_at,
            resolved_entity_id,
            _json(artifact_metadata),
        ),
    ).fetchone()


def _event_scope(config: ChronicleConfig, alias: str = "e", **names: str | None) -> tuple[str, tuple[str, ...]]:
    """SQL keeping events in a scope, whichever spelling each name was written in (FR-14)."""
    return config.identities.scope(**names).where(
        domain=f"{alias}.domain", project=f"{alias}.project", task=f"{alias}.task_id")


def store_event(
    config: ChronicleConfig,
    entry: dict[str, Any],
    *,
    source_kind: str = "agent_command",
    imported_from: str = "chronicle.record",
    connection: sqlite3.Connection | None = None,
) -> dict[str, Any]:
    payload = _event_payload(entry)
    event_id = payload.get("id") or str(uuid.uuid4())
    recorded_at_utc = payload.get("recorded_at") or utc_now()
    payload["id"] = event_id
    payload["recorded_at"] = recorded_at_utc

    entity_id, entity_type = None, None

    def _store(active_connection: sqlite3.Connection) -> None:
        nonlocal entity_id, entity_type
        entity_id, entity_type = _ensure_project_entity(
            active_connection,
            payload.get("project"),
            recorded_at_utc,
        )

        active_connection.execute(
            """
            INSERT INTO events(
                id,
                occurred_at_utc,
                occurred_at_local,
                timezone,
                recorded_at_utc,
                actor,
                event_type,
                category,
                entity_type,
                entity_id,
                project,
                task_id,
                text,
                why,
                domain,
                visibility,
                source_kind,
                source_path,
                source_hash,
                payload_json,
                written_by,
                content_hash
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                event_id,
                recorded_at_utc,
                to_local_iso(recorded_at_utc, config.timezone),
                config.timezone,
                recorded_at_utc,
                payload.get("agent"),
                payload.get("event_type") or f"agent.{payload.get('category') or 'note'}",
                payload.get("category"),
                entity_type,
                entity_id,
                payload.get("project"),
                payload.get("task_id"),
                payload.get("text") or "",
                payload.get("why"),
                payload.get("domain"),
                guard_visibility(payload.get("memory_guard")),
                source_kind,
                (payload.get("source_files") or [None])[0],
                None,
                _json(payload),
                imported_from,
                payload.get("content_hash"),
            ),
        )

    if connection is not None:
        _store(connection)
    else:
        with open_connection(config) as connection, connection:
            _store(connection)

    payload["entity_id"] = entity_id
    payload["entity_type"] = entity_type
    return payload


def store_snapshot(
    config: ChronicleConfig,
    snapshot: dict[str, Any],
) -> dict[str, Any]:
    payload = dict(snapshot)
    payload.setdefault("id", str(uuid.uuid4()))
    payload.setdefault("captured_at_utc", utc_now())
    payload.setdefault("captured_at_local", to_local_iso(payload["captured_at_utc"], config.timezone))
    payload.setdefault("timezone", config.timezone)

    with open_connection(config) as connection, connection:
        stored = snapshot_payload_to_store(connection, payload)
        connection.execute(
            """
            INSERT INTO snapshots(
                id,
                captured_at_utc,
                captured_at_local,
                timezone,
                agent,
                domain,
                title,
                focus,
                label,
                summary_text,
                payload_json
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(id) DO UPDATE SET
                captured_at_utc = excluded.captured_at_utc,
                captured_at_local = excluded.captured_at_local,
                timezone = excluded.timezone,
                agent = excluded.agent,
                domain = excluded.domain,
                title = excluded.title,
                focus = excluded.focus,
                label = excluded.label,
                summary_text = excluded.summary_text,
                payload_json = excluded.payload_json
            """,
            (
                payload["id"],
                payload["captured_at_utc"],
                payload["captured_at_local"],
                payload["timezone"],
                payload.get("agent"),
                payload.get("domain"),
                payload.get("title"),
                payload.get("focus"),
                payload.get("label"),
                snapshot_summary(payload),
                _json(stored),
            ),
        )
    return payload


def snapshot_payload_to_store(connection: sqlite3.Connection, payload: dict[str, Any]) -> dict[str, Any]:
    """The payload as a snapshot row keeps it: recent_ledger holds event ids, not copies.

    A reader takes each event as it is now (_snapshot_row_to_entry), so an
    event quarantined after the capture stays out. Only an entry with the id of
    an event in this database becomes that id; anything else is kept as it is.
    What the Mem0 mirror added to a capture (RETIRED_SNAPSHOT_KEYS) is left out.
    """
    payload = {key: value for key, value in payload.items() if key not in RETIRED_SNAPSHOT_KEYS}
    ledger = payload.get("recent_ledger")
    if not isinstance(ledger, list):
        return payload
    ids = [entry.get("id") for entry in ledger if isinstance(entry, dict) and isinstance(entry.get("id"), str)]
    known = {
        row[0]
        for row in connection.execute(
            "SELECT id FROM events WHERE id IN (" + ", ".join("?" for _ in ids) + ")", ids
        )
    } if ids else set()
    return {**payload, "recent_ledger": [
        entry["id"] if isinstance(entry, dict) and _ledger_id(entry) in known else entry for entry in ledger
    ]}


def _ledger_id(entry: dict[str, Any]) -> str | None:
    """The event id a ledger copy names, if it names one."""
    event_id = entry.get("id")
    return event_id if isinstance(event_id, str) else None


def _event_row_to_entry(row: sqlite3.Row) -> dict[str, Any]:
    payload = _load_json(row["payload_json"])
    return {
        "id": row["id"],
        "task_id": row["task_id"],
        "session_id": payload.get("session_id"),
        "checkpoint": payload.get("checkpoint"),
        "fact": payload.get("fact"),
        **{relation: payload[relation] for relation in RELATIONS if payload.get(relation)},
        "recorded_at": row["occurred_at_utc"],
        "agent": payload.get("agent") or row["actor"],
        "branch": payload.get("branch"),
        "domain": row["domain"],
        "category": row["category"],
        "project": row["project"] or _project_from_entity_id(row["entity_id"]),
        "text": row["text"],
        "why": row["why"],
        "source_files": payload.get("source_files") or [],
        "entity_id": row["entity_id"],
        "memory_guard": payload.get("memory_guard"),
        "visibility": row["visibility"],
    }


# One event row as _event_row_to_entry reads it; the caller adds WHERE.
_EVENT_ROW_SQL = """
    SELECT e.id, e.occurred_at_utc, e.actor, e.category, e.entity_id, e.text, e.why,
           e.domain, e.project, e.task_id, e.visibility, e.payload_json
    FROM events AS e
"""


def _snapshot_row_to_entry(
    connection: sqlite3.Connection, row: sqlite3.Row, *, visibility: str = "default"
) -> dict[str, Any]:
    """A snapshot as readers get it: its recent_ledger holds the events, as they are now.

    Every reader of a snapshot payload goes through here. The ledger holds
    event ids (0.25 on), or copies of the events; an id becomes the event as it
    is now. Unless visibility is raw, an event quarantined after the capture
    leaves the ledger with it.
    """
    payload = _load_json(row["payload_json"])
    payload.setdefault("id", row["id"])
    payload.setdefault("captured_at_utc", row["captured_at_utc"])
    ledger = payload.get("recent_ledger")
    if isinstance(ledger, list):
        payload["recent_ledger"] = _resolve_ledger(connection, ledger, include_quarantined=visibility == "raw")
    return payload


def _resolve_ledger(connection: sqlite3.Connection, ledger: list[Any], *, include_quarantined: bool) -> list[Any]:
    ids = [entry if isinstance(entry, str) else _ledger_id(entry) for entry in ledger if isinstance(entry, (str, dict))]
    ids = [event_id for event_id in ids if event_id is not None]
    rows = {
        row["id"]: row
        for row in connection.execute(
            _EVENT_ROW_SQL + " WHERE e.id IN (" + ", ".join("?" for _ in ids) + ")", ids
        )
    } if ids else {}
    visible: list[Any] = []
    for entry in ledger:
        if isinstance(entry, str) and entry in rows:
            row = rows[entry]
            if include_quarantined or row["visibility"] != "raw_only":
                visible.append(_event_row_to_entry(row))
        elif isinstance(entry, dict):
            row = rows.get(_ledger_id(entry))
            # A copy of an event this database no longer holds keeps the guard it was captured with.
            hidden = row["visibility"] if row is not None else guard_visibility(entry.get("memory_guard"))
            if include_quarantined or hidden != "raw_only":
                visible.append(entry)
        elif include_quarantined:  # a raw read keeps what it cannot resolve, as stored
            visible.append(entry)
    return visible


def fetch_recent_events(
    config: ChronicleConfig,
    *,
    limit: int = 10,
    domain: str | None = None,
    visibility: str = "default",
    connection: sqlite3.Connection | None = None,
) -> list[dict[str, Any]]:
    resolved_visibility = _normalize_event_visibility(visibility)
    scope_sql, scope_params = _event_scope(config, domain=domain)
    def _fetch(active_connection: sqlite3.Connection) -> list[sqlite3.Row]:
        return active_connection.execute(
            """
            SELECT
                e.id,
                e.occurred_at_utc,
                e.actor,
                e.category,
                e.entity_id,
                e.text,
                e.why,
                e.domain,
                e.project,
                e.task_id,
                e.visibility,
                e.payload_json
            FROM events AS e
            WHERE (? = 'raw' OR e.visibility != 'raw_only')
              AND """ + scope_sql + """
            ORDER BY e.occurred_at_utc DESC
            LIMIT ?
            """,
            (resolved_visibility, *scope_params, limit),
        ).fetchall()

    if connection is not None:
        rows = _fetch(connection)
    else:
        with open_connection(config) as connection:
            rows = _fetch(connection)
    return [_event_row_to_entry(row) for row in rows]


def fetch_latest_snapshot(
    config: ChronicleConfig,
    *,
    domain: str | None = None,
) -> dict[str, Any] | None:
    scope_sql, scope_params = config.identities.scope(domain=domain).where(domain="domain", project="NULL", task="NULL")
    with open_connection(config) as connection:
        row = connection.execute(
            """
            SELECT id, captured_at_utc, payload_json
            FROM snapshots
            WHERE """ + scope_sql + """
            ORDER BY captured_at_utc DESC
            LIMIT 1
            """,
            scope_params,
        ).fetchone()
        return _snapshot_row_to_entry(connection, row) if row else None


def fetch_project_events(
    config: ChronicleConfig,
    *,
    project: str,
    limit: int = 20,
    visibility: str = "default",
) -> list[dict[str, Any]]:
    resolved_visibility = _normalize_event_visibility(visibility)
    scope = config.identities.scope(project=project)
    project_sql, project_params = _event_scope(config, project=project)
    entity_ids = [f"project:{_slugify(form)}" for form in scope.projects]
    with open_connection(config) as connection:
        rows = connection.execute(
            """
            SELECT
                e.id,
                e.occurred_at_utc,
                e.actor,
                e.category,
                e.entity_id,
                e.text,
                e.why,
                e.domain,
                e.project,
                e.task_id,
                e.visibility,
                e.payload_json
            FROM events AS e
            WHERE (? = 'raw' OR e.visibility != 'raw_only')
              AND (e.entity_id IN (""" + ", ".join("?" for _ in entity_ids) + """) OR """ + project_sql + """)
            ORDER BY e.occurred_at_utc DESC
            LIMIT ?
            """,
            (resolved_visibility, *entity_ids, *project_params, limit),
        ).fetchall()
    return [_event_row_to_entry(row) for row in rows]


def search_events(
    config: ChronicleConfig,
    *,
    query: str,
    limit: int = 10,
    domain: str | None = None,
    visibility: str = "default",
    project: str | None = None,
    task_id: str | None = None,
) -> list[dict[str, Any]]:
    """Events holding every query term in their text, reason or checkpoint, best BM25 first.

    Recall does not use it: it ranks events that hold any of the terms (``recall_candidates``).
    """
    resolved_visibility = _normalize_event_visibility(visibility)
    scope_sql, scope_params = _event_scope(config, domain=domain, project=project, task_id=task_id)
    with open_connection(config) as connection:
        rows = connection.execute(
            """
            SELECT
                e.id,
                e.occurred_at_utc,
                e.actor,
                e.category,
                e.entity_id,
                e.text,
                e.why,
                e.domain,
                e.project,
                e.task_id,
                e.visibility,
                e.payload_json
            FROM events_fts
            JOIN events AS e
                ON e.id = events_fts.event_id
            WHERE (? = 'raw' OR e.visibility != 'raw_only')
              AND events_fts MATCH ?
              AND """ + scope_sql + """
            ORDER BY bm25(events_fts), e.occurred_at_utc DESC, e.id
            LIMIT ?
            """,
            (resolved_visibility, strict_query(query_terms(query)), *scope_params, limit),
        ).fetchall()
    return [_event_row_to_entry(row) for row in rows]


def checkpoint_text(payload: dict[str, Any] | None) -> str:
    """Every string of an event's checkpoint, as migration 0019 indexes them."""
    checkpoint = (payload or {}).get("checkpoint")
    if not isinstance(checkpoint, dict):
        return ""
    parts: list[str] = []
    for value in checkpoint.values():
        parts += [value] if isinstance(value, str) else [item for item in value or [] if isinstance(item, str)]
    return " ".join(parts)


def term_frequencies(connection: sqlite3.Connection, table: str, forms: list[Term]) -> list[int]:
    """In how many rows of a full-text *table* each term occurs."""
    return [connection.execute(f"SELECT count(*) FROM {table} WHERE {table} MATCH ?",  # noqa: S608 - our own table name
                               (form.expression,)).fetchone()[0] for form in forms]


@dataclass
class RecallPool:
    """The events a recall may return, read in one snapshot."""

    vectors: dict[str, dict[str, Any]]  # every event in scope: its time, and its vector or None
    word_scores: dict[str, float]  # BM25 (higher is better) of the events that hold a query term
    texts: dict[str, dict[str, Any]]  # what those events say, their current facts included
    frequencies: list[int]
    total: int


# How much a word counts by where it stands: the text, the reason, the checkpoint; a fact's value like the text.
_EVENT_COLUMN_WEIGHTS = "0.0, 1.0, 0.6, 0.5"


def recall_candidates(
    config: ChronicleConfig,
    *,
    forms: list[Term],
    limit: int,
    domain: str | None = None,
    project: str | None = None,
    task_id: str | None = None,
    model_key: str | None = None,
) -> RecallPool:
    """The events in scope with their vectors, and those that hold any query term with their BM25.

    An event whose fact was replaced since is left out: what it says is no longer
    so. One whose fact was retired without a successor stays: it is history.
    """
    from .embeddings import active_profile

    key = model_key or active_profile().key
    scope_sql, scope_params = _event_scope(config, domain=domain, project=project, task_id=task_id)
    with open_connection(config) as connection:
        connection.execute("BEGIN")  # the pool and the word matches come from one snapshot
        try:
            pool = {row["id"]: dict(row) for row in connection.execute(
                """SELECT e.id, e.occurred_at_utc, ev.dim, ev.vector
                FROM events e LEFT JOIN event_vectors ev ON ev.event_id = e.id AND ev.model_key = ?
                WHERE e.visibility != 'raw_only'
                  AND """ + scope_sql + """
                  AND NOT EXISTS (SELECT 1 FROM facts f JOIN fact_supersessions s ON s.old_fact_id = f.id
                      WHERE f.status != 'active' AND (f.event_id=e.id
                      OR EXISTS (SELECT 1 FROM event_observations obs WHERE obs.event_id=e.id
                          AND json_extract(obs.payload_json,'$.fact_id')=f.id)))
                """, (key, *scope_params))}
            scores: dict[str, float] = {}
            frequencies: list[int] = []
            total = connection.execute("SELECT count(*) FROM events").fetchone()[0]
            if forms and pool:
                wanted = any_query(forms)
                for sql in (
                    f"""SELECT events_fts.event_id, -bm25(events_fts, {_EVENT_COLUMN_WEIGHTS}) AS score
                    FROM events_fts JOIN events e ON e.id = events_fts.event_id
                    WHERE events_fts MATCH ? AND e.visibility != 'raw_only' AND """,
                    """SELECT f.event_id, -bm25(facts_fts) AS score
                    FROM facts_fts JOIN current_facts f ON f.row_id = facts_fts.rowid JOIN events e ON e.id = f.event_id
                    WHERE facts_fts MATCH ? AND e.visibility != 'raw_only' AND """,
                ):
                    for event_id, score in connection.execute(
                        sql + scope_sql + " ORDER BY score DESC, e.occurred_at_utc DESC, e.id LIMIT ?",
                        (wanted, *scope_params, limit),
                    ):
                        if event_id in pool:
                            scores[event_id] = max(score, scores.get(event_id, score))
                frequencies = term_frequencies(connection, "events_fts", forms)
            return RecallPool(pool, scores, _event_texts(connection, list(scores)), frequencies, total)
        finally:
            connection.rollback()


def _event_texts(connection: sqlite3.Connection, event_ids: list[str]) -> dict[str, dict[str, Any]]:
    """What each event says, by field, with the current fact it set."""
    texts: dict[str, dict[str, Any]] = {}
    for start in range(0, len(event_ids), 500):
        batch = event_ids[start:start + 500]
        marks = ",".join("?" for _ in batch)
        for row in connection.execute(f"SELECT id, text, why, payload_json FROM events WHERE id IN ({marks})", batch):
            texts[row["id"]] = {"text": row["text"], "why": row["why"], "facts": [],
                                "checkpoint": checkpoint_text(json.loads(row["payload_json"] or "{}"))}
        for row in connection.execute(
            f"SELECT id, event_id, slot_key, value_key FROM current_facts WHERE event_id IN ({marks})", batch,
        ):
            texts[row["event_id"]]["facts"].append({"id": row["id"], "slot": row["slot_key"], "value": row["value_key"]})
    return texts


def event_texts(config: ChronicleConfig, event_ids: list[str]) -> dict[str, dict[str, Any]]:
    """What each of *event_ids* says: its text, reason, checkpoint and current facts."""
    with open_connection(config) as connection:
        return _event_texts(connection, event_ids)


def fetch_events_between(
    config: ChronicleConfig,
    *,
    start_utc: str,
    end_utc: str,
    domain: str | None = None,
    limit: int = 500,
    visibility: str = "default",
    exclude_source_kinds: tuple[str, ...] = (),
    newest: bool = False,
) -> list[dict[str, Any]]:
    """Events in a window, oldest first; with ``newest``, the latest ``limit`` of them."""
    resolved_visibility = _normalize_event_visibility(visibility)
    excluded_sql, excluded_params = _source_kind_exclusion(exclude_source_kinds)
    scope_sql, scope_params = _event_scope(config, domain=domain)
    with open_connection(config) as connection:
        rows = connection.execute(
            """
            SELECT
                e.id,
                e.occurred_at_utc,
                e.actor,
                e.category,
                e.entity_id,
                e.text,
                e.why,
                e.domain,
                e.project,
                e.task_id,
                e.visibility,
                e.payload_json
            FROM events AS e
            WHERE (? = 'raw' OR e.visibility != 'raw_only')
              AND e.occurred_at_utc >= ?
              AND e.occurred_at_utc <= ?
              AND """ + scope_sql + excluded_sql + """
            ORDER BY e.occurred_at_utc """ + ("DESC" if newest else "ASC") + """
            LIMIT ?
            """,
            (resolved_visibility, start_utc, end_utc, *scope_params, *excluded_params, limit),
        ).fetchall()
    entries = [_event_row_to_entry(row) for row in rows]
    return entries[::-1] if newest else entries


def _source_kind_exclusion(source_kinds: tuple[str, ...]) -> tuple[str, tuple[str, ...]]:
    if not source_kinds:
        return "", ()
    placeholders = ", ".join("?" for _ in source_kinds)
    return f"\n              AND COALESCE(e.source_kind, '') NOT IN ({placeholders})", tuple(source_kinds)


def fingerprint_events_between(
    config: ChronicleConfig,
    *,
    start_utc: str,
    end_utc: str,
    exclude_source_kinds: tuple[str, ...] = (),
) -> tuple[int, str]:
    """Count and sha256 of every visible event in a window, with no row limit.

    A change signal that also moves when an event is edited, hidden or swapped
    for another while the count stays the same.
    """
    excluded_sql, excluded_params = _source_kind_exclusion(exclude_source_kinds)
    digest = hashlib.sha256()
    count = 0
    with open_connection(config) as connection:
        rows = connection.execute(
            """
            SELECT e.id, e.category, e.text, e.why
            FROM events AS e
            WHERE e.visibility != 'raw_only'
              AND e.occurred_at_utc >= ?
              AND e.occurred_at_utc <= ?""" + excluded_sql + """
            ORDER BY e.occurred_at_utc ASC, e.id ASC
            """,
            (start_utc, end_utc, *excluded_params),
        )
        for row in rows:
            count += 1
            # JSON keeps field boundaries and NULL apart from "" unambiguous.
            fields = [row["id"], row["category"], row["text"], row["why"]]
            digest.update(json.dumps(fields, ensure_ascii=False).encode("utf-8") + b"\n")
    return count, digest.hexdigest()


def start_ingest_run(
    config: ChronicleConfig,
    *,
    adapter: str,
    source_ref: str | None = None,
    source_hash: str | None = None,
    metadata: dict[str, Any] | None = None,
) -> str:
    run_id = str(uuid.uuid4())
    with open_connection(config) as connection, connection:
        connection.execute(
            """
            INSERT INTO ingest_runs(
                id,
                adapter,
                started_at_utc,
                status,
                source_ref,
                source_hash,
                metadata_json
            )
            VALUES (?, ?, ?, 'running', ?, ?, ?)
            """,
            (run_id, adapter, utc_now(), source_ref, source_hash, _json(metadata) if metadata else None),
        )
    return run_id


def finish_ingest_run(
    config: ChronicleConfig,
    *,
    run_id: str,
    status: str,
    items_seen: int,
    items_written: int,
    error_text: str | None = None,
    metadata: dict[str, Any] | None = None,
) -> None:
    with open_connection(config) as connection, connection:
        connection.execute(
            """
            UPDATE ingest_runs
            SET finished_at_utc = ?,
                status = ?,
                items_seen = ?,
                items_written = ?,
                error_text = ?,
                metadata_json = COALESCE(?, metadata_json)
            WHERE id = ?
            """,
            (
                utc_now(),
                status,
                items_seen,
                items_written,
                error_text,
                _json(metadata) if metadata else None,
                run_id,
            ),
        )


def stage_artifact_from_path(
    config: ChronicleConfig,
    *,
    source_path: Path,
    artifact_type: str,
    observed_at_utc: str | None = None,
    metadata: dict[str, Any] | None = None,
) -> dict[str, Any] | None:
    """Do the filesystem half of artifact storage: hash and copy, no DB writes.

    Split out so callers can stage files *outside* a write transaction — the
    copy of a 25MB file must not hold SQLite's single write lock. Staging is
    idempotent (content-addressed destination), so a later rollback leaves an
    unreferenced blob rather than a corrupt row.

    Returns the kwargs `persist_staged_artifact` needs, or None when the file
    is missing or policy says skip.
    """
    if not source_path.exists() or not source_path.is_file():
        return None

    observed_at = observed_at_utc or utc_now()
    source_size = source_path.stat().st_size
    # Decide before hashing: reading a file the policy skips (a multi-GB
    # attachment) only delayed the write it was attached to.
    storage_mode, skip_reason = _artifact_decision(
        config,
        source_path=source_path,
        source_size=source_size,
    )
    if storage_mode == "skip":
        return None
    sha256 = _file_sha256(source_path)
    mime_type = mimetypes.guess_type(source_path.name)[0]
    artifact_metadata = dict(metadata or {})
    artifact_metadata.setdefault("source_name", source_path.name)
    artifact_metadata.setdefault("source_size", source_size)

    if storage_mode == "copy":
        storage_path, sha256 = _archive_source(
            source_path,
            artifact_type=artifact_type,
            source_sha256=sha256,
            artifact_dir=config.artifact_dir,
            metadata=artifact_metadata,
        )
        resolved_storage_path = str(storage_path)
    else:
        resolved_storage_path = _pointer_storage_path(artifact_type, sha256, source_path.name)
        artifact_metadata["storage_mode"] = "pointer_only"
        artifact_metadata["pointer_reason"] = skip_reason

    return {
        "source_path": source_path,
        "artifact_type": artifact_type,
        "sha256": sha256,
        "storage_path": resolved_storage_path,
        "mime_type": mime_type,
        "observed_at": observed_at,
        "metadata": artifact_metadata,
    }


def persist_staged_artifact(
    connection: sqlite3.Connection,
    staged: dict[str, Any],
    *,
    entity_type: str | None = None,
    entity_name: str | None = None,
    entity_id: str | None = None,
) -> dict[str, Any]:
    """Insert the DB row for an artifact already staged on disk."""
    resolved_entity_id = entity_id
    if entity_type and entity_name and not resolved_entity_id:
        resolved_entity_id, _ = _ensure_entity(
            connection,
            entity_type,
            entity_name,
            staged["observed_at"],
            metadata={"source_path": str(staged["source_path"])},
        )

    row = _store_artifact_record(
        connection,
        artifact_id=str(uuid.uuid4()),
        artifact_type=staged["artifact_type"],
        sha256=staged["sha256"],
        storage_path=staged["storage_path"],
        source_path=str(staged["source_path"]),
        mime_type=staged["mime_type"],
        observed_at=staged["observed_at"],
        resolved_entity_id=resolved_entity_id,
        artifact_metadata=staged["metadata"],
    )
    return {
        "id": row["id"],
        "artifact_type": row["artifact_type"],
        "sha256": row["sha256"],
        "storage_path": row["storage_path"],
        "source_path": str(staged["source_path"]),
        "entity_id": row["entity_id"],
    }


def store_artifact_from_path(
    config: ChronicleConfig,
    *,
    source_path: Path,
    artifact_type: str,
    observed_at_utc: str | None = None,
    entity_type: str | None = None,
    entity_name: str | None = None,
    entity_id: str | None = None,
    metadata: dict[str, Any] | None = None,
    connection: sqlite3.Connection | None = None,
) -> dict[str, Any] | None:
    if not source_path.exists() or not source_path.is_file():
        return None

    observed_at = observed_at_utc or utc_now()
    source_size = source_path.stat().st_size
    sha256 = _file_sha256(source_path)
    mime_type = mimetypes.guess_type(source_path.name)[0]
    artifact_metadata = dict(metadata or {})
    artifact_metadata.setdefault("source_name", source_path.name)
    artifact_metadata.setdefault("source_size", source_size)

    storage_mode, skip_reason = _artifact_decision(
        config,
        source_path=source_path,
        source_size=source_size,
    )
    if storage_mode == "skip":
        return None

    if storage_mode == "copy":
        storage_path, sha256 = _archive_source(
            source_path,
            artifact_type=artifact_type,
            source_sha256=sha256,
            artifact_dir=config.artifact_dir,
            metadata=artifact_metadata,
        )
        resolved_storage_path = str(storage_path)
    else:
        resolved_storage_path = _pointer_storage_path(artifact_type, sha256, source_path.name)
        artifact_metadata["storage_mode"] = "pointer_only"
        artifact_metadata["pointer_reason"] = skip_reason

    def _persist(active_connection: sqlite3.Connection) -> dict[str, Any]:
        resolved_entity_id = entity_id
        if entity_type and entity_name and not resolved_entity_id:
            resolved_entity_id, _ = _ensure_entity(
                active_connection,
                entity_type,
                entity_name,
                observed_at,
                metadata={"source_path": str(source_path)},
            )

        return _store_artifact_record(
            active_connection,
            artifact_id=str(uuid.uuid4()),
            artifact_type=artifact_type,
            sha256=sha256,
            storage_path=resolved_storage_path,
            source_path=str(source_path),
            mime_type=mime_type,
            observed_at=observed_at,
            resolved_entity_id=resolved_entity_id,
            artifact_metadata=artifact_metadata,
        )

    if connection is not None:
        row = _persist(connection)
    else:
        with open_connection(config) as scoped_connection, scoped_connection:
            row = _persist(scoped_connection)

    return {
        "id": row["id"],
        "artifact_type": row["artifact_type"],
        "sha256": row["sha256"],
        "storage_path": row["storage_path"],
        "source_path": str(source_path),
        "entity_id": row["entity_id"],
    }


def store_artifact_text(
    config: ChronicleConfig,
    *,
    artifact_type: str,
    content: str,
    filename: str,
    observed_at_utc: str | None = None,
    entity_type: str | None = None,
    entity_name: str | None = None,
    entity_id: str | None = None,
    metadata: dict[str, Any] | None = None,
) -> dict[str, Any]:
    observed_at = observed_at_utc or utc_now()
    redaction = redact(content)
    payload = redaction.text.encode("utf-8")
    sha256 = _bytes_sha256(payload)
    if len(payload) > config.artifact_max_copy_bytes:
        raise ValueError(
            f"Generated artifact `{filename}` exceeds max copy size of {config.artifact_max_copy_bytes} bytes."
        )
    relative_storage = Path(artifact_type) / sha256[:2] / sha256[2:4] / f"{sha256}-{filename}"
    storage_path = config.artifact_dir / relative_storage
    storage_path.parent.mkdir(parents=True, exist_ok=True)
    _ensure_bytes_at_path(storage_path, payload, sha256=sha256)

    artifact_metadata = dict(metadata or {})
    artifact_metadata.setdefault("source_name", filename)
    artifact_metadata.setdefault("source_size", len(payload))
    if redaction.count:
        artifact_metadata["redactions"] = dict(redaction.counts)

    with open_connection(config) as connection, connection:
        resolved_entity_id = entity_id
        if entity_type and entity_name and not resolved_entity_id:
            resolved_entity_id, _ = _ensure_entity(
                connection,
                entity_type,
                entity_name,
                observed_at,
                metadata={"generated": True},
            )

        row = _store_artifact_record(
            connection,
            artifact_id=str(uuid.uuid4()),
            artifact_type=artifact_type,
            sha256=sha256,
            storage_path=str(storage_path),
            source_path=None,
            mime_type=mimetypes.guess_type(filename)[0] or "text/plain",
            observed_at=observed_at,
            resolved_entity_id=resolved_entity_id,
            artifact_metadata=artifact_metadata,
        )

    return {
        "id": row["id"],
        "artifact_type": row["artifact_type"],
        "sha256": row["sha256"],
        "storage_path": row["storage_path"],
        "source_path": None,
        "entity_id": row["entity_id"],
    }


def link_artifact(
    config: ChronicleConfig,
    *,
    artifact_id: str,
    target_type: str,
    target_id: str,
    link_role: str,
    metadata: dict[str, Any] | None = None,
    connection: sqlite3.Connection | None = None,
) -> str:
    link_id = str(uuid.uuid4())

    def _persist(active_connection: sqlite3.Connection) -> str:
        resolved_id = link_id
        existing = active_connection.execute(
            """
            SELECT id
            FROM artifact_links
            WHERE artifact_id = ? AND target_type = ? AND target_id = ? AND link_role = ?
            LIMIT 1
            """,
            (artifact_id, target_type, target_id, link_role),
        ).fetchone()
        if existing:
            resolved_id = existing["id"]
        active_connection.execute(
            """
            INSERT INTO artifact_links(
                id,
                artifact_id,
                target_type,
                target_id,
                link_role,
                created_at_utc,
                metadata_json
            )
            VALUES (?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(artifact_id, target_type, target_id, link_role) DO UPDATE SET
                metadata_json = COALESCE(excluded.metadata_json, artifact_links.metadata_json)
            """,
            (
                resolved_id,
                artifact_id,
                target_type,
                target_id,
                link_role,
                utc_now(),
                _json(metadata) if metadata else None,
            ),
        )
        return resolved_id

    if connection is not None:
        return _persist(connection)
    with open_connection(config) as scoped_connection, scoped_connection:
        return _persist(scoped_connection)


def upsert_relation(
    config: ChronicleConfig,
    *,
    from_entity_type: str,
    from_entity_name: str,
    relation_type: str,
    to_entity_type: str,
    to_entity_name: str,
    rationale: str | None = None,
    metadata: dict[str, Any] | None = None,
) -> dict[str, Any]:
    created_at = utc_now()
    with open_connection(config) as connection, connection:
        from_entity_id, _ = _ensure_entity(connection, from_entity_type, from_entity_name, created_at)
        to_entity_id, _ = _ensure_entity(connection, to_entity_type, to_entity_name, created_at)
        existing = connection.execute(
            """
            SELECT id
            FROM relations
            WHERE from_entity_id = ? AND relation_type = ? AND to_entity_id = ?
            LIMIT 1
            """,
            (from_entity_id, relation_type, to_entity_id),
        ).fetchone()
        relation_id = existing["id"] if existing else str(uuid.uuid4())
        connection.execute(
            """
            INSERT INTO relations(
                id,
                from_entity_id,
                relation_type,
                to_entity_id,
                rationale,
                metadata_json,
                created_at_utc
            )
            VALUES (?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(from_entity_id, relation_type, to_entity_id) DO UPDATE SET
                rationale = COALESCE(excluded.rationale, relations.rationale),
                metadata_json = COALESCE(excluded.metadata_json, relations.metadata_json)
            """,
            (
                relation_id,
                from_entity_id,
                relation_type,
                to_entity_id,
                rationale,
                _json(metadata) if metadata else None,
                created_at,
            ),
        )
    return {
        "id": relation_id,
        "from_entity_id": from_entity_id,
        "relation_type": relation_type,
        "to_entity_id": to_entity_id,
    }


def fetch_relations_for_entity(
    config: ChronicleConfig,
    *,
    entity_id: str,
) -> list[dict[str, Any]]:
    with open_connection(config) as connection:
        rows = connection.execute(
            """
            SELECT
                r.id,
                r.from_entity_id,
                r.relation_type,
                r.to_entity_id,
                r.rationale,
                r.metadata_json,
                src.name AS from_name,
                dst.name AS to_name
            FROM relations AS r
            JOIN entities AS src
                ON src.id = r.from_entity_id
            JOIN entities AS dst
                ON dst.id = r.to_entity_id
            WHERE r.from_entity_id = ? OR r.to_entity_id = ?
            ORDER BY r.created_at_utc DESC
            """,
            (entity_id, entity_id),
        ).fetchall()
    return [
        {
            "id": row["id"],
            "from_entity_id": row["from_entity_id"],
            "from_name": row["from_name"],
            "relation_type": row["relation_type"],
            "to_entity_id": row["to_entity_id"],
            "to_name": row["to_name"],
            "rationale": row["rationale"],
            "metadata": _load_json(row["metadata_json"]),
        }
        for row in rows
    ]


def store_projection_run(
    config: ChronicleConfig,
    *,
    projection_name: str,
    target_path: Path,
    snapshot_id: str | None,
    status: str,
    content_sha256: str,
    metadata: dict[str, Any] | None = None,
) -> str:
    run_id = str(uuid.uuid4())
    with open_connection(config) as connection, connection:
        connection.execute(
            """
            INSERT INTO projection_runs(
                id,
                projection_name,
                target_path,
                snapshot_id,
                rendered_at_utc,
                status,
                content_sha256,
                metadata_json
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                run_id,
                projection_name,
                str(target_path),
                snapshot_id,
                utc_now(),
                status,
                content_sha256,
                _json(metadata) if metadata else None,
            ),
        )
    return run_id


def fetch_latest_projection_run(
    config: ChronicleConfig,
    *,
    projection_name: str | None = None,
) -> dict[str, Any] | None:
    with open_connection(config) as connection:
        row = connection.execute(
            """
            SELECT id, projection_name, target_path, snapshot_id, rendered_at_utc, status, content_sha256, metadata_json
            FROM projection_runs
            WHERE (? IS NULL OR projection_name = ?)
            ORDER BY rendered_at_utc DESC
            LIMIT 1
            """,
            (projection_name, projection_name),
        ).fetchone()
    if not row:
        return None
    return dict(row) | {"metadata": _load_json(row["metadata_json"])}


def start_automation_run(
    config: ChronicleConfig,
    *,
    job_name: str,
    trigger_source: str = "manual",
    run_key: str | None = None,
    details: dict[str, Any] | None = None,
    retry_failed: bool = False,
    stale_ttl_hours: float | int = DEFAULT_STALE_RUN_TTL_HOURS,
) -> tuple[str, bool]:
    run_id = str(uuid.uuid4())
    started_at = utc_now()
    started_dt = _parse_iso(started_at)
    with open_connection(config) as connection, connection:
        if run_key:
            existing = connection.execute(
                """
                SELECT id, status, run_key, started_at_utc, details_json, finished_at_utc
                FROM automation_runs
                WHERE job_name = ? AND run_key = ?
                LIMIT 1
                """,
                (job_name, run_key),
            ).fetchone()
            if existing:
                if existing["status"] == "running":
                    if _is_stale_run(existing["started_at_utc"], now=started_dt, ttl_hours=stale_ttl_hours):
                        _retire_stale_automation_run(
                            connection,
                            existing,
                            marked_at_utc=started_at,
                            ttl_hours=stale_ttl_hours,
                            reason="stale running row exceeded TTL",
                            move_run_key=True,
                        )
                    else:
                        return existing["id"], False
                elif existing["status"] == STALE_RUN_STATUS:
                    _retire_stale_automation_run(
                        connection,
                        existing,
                        marked_at_utc=started_at,
                        ttl_hours=stale_ttl_hours,
                        reason="stale_failed row retired before new run",
                        move_run_key=True,
                    )
                elif retry_failed and existing["status"] in {"failed", "failed_soft", "deferred"}:
                    retry_details = {
                        "retry": {
                            "previous_status": existing["status"],
                            "previous_finished_at_utc": existing["finished_at_utc"],
                            "retried_at_utc": started_at,
                        }
                    }
                    if details:
                        retry_details.update(details)
                    connection.execute(
                        """
                        UPDATE automation_runs
                        SET trigger_source = ?,
                            started_at_utc = ?,
                            finished_at_utc = NULL,
                            status = 'running',
                            details_json = ?,
                            event_id = NULL,
                            snapshot_id = NULL
                        WHERE id = ?
                        """,
                        (trigger_source, started_at, _json(retry_details), existing["id"]),
                    )
                    return existing["id"], True
                else:
                    return existing["id"], False
        connection.execute(
            """
            INSERT INTO automation_runs(
                id,
                job_name,
                run_key,
                trigger_source,
                started_at_utc,
                status,
                details_json
            )
            VALUES (?, ?, ?, ?, ?, 'running', ?)
            """,
            (run_id, job_name, run_key, trigger_source, started_at, _json(details) if details else None),
        )
    return run_id, True


def finish_automation_run(
    config: ChronicleConfig,
    *,
    run_id: str,
    status: str,
    details: dict[str, Any] | None = None,
    event_id: str | None = None,
    snapshot_id: str | None = None,
) -> None:
    with open_connection(config) as connection, connection:
        connection.execute(
            """
            UPDATE automation_runs
            SET finished_at_utc = ?,
                status = ?,
                details_json = COALESCE(?, details_json),
                event_id = COALESCE(?, event_id),
                snapshot_id = COALESCE(?, snapshot_id)
            WHERE id = ?
            """,
            (utc_now(), status, _json(details) if details else None, event_id, snapshot_id, run_id),
        )


def fetch_automation_run(
    config: ChronicleConfig,
    *,
    job_name: str,
    run_key: str,
) -> dict[str, Any] | None:
    with open_connection(config) as connection:
        row = connection.execute(
            """
            SELECT *
            FROM automation_runs
            WHERE job_name = ? AND run_key = ?
            LIMIT 1
            """,
            (job_name, run_key),
        ).fetchone()
    if not row:
        return None
    payload = dict(row)
    payload["details"] = _load_json(row["details_json"])
    return payload


def fetch_latest_automation_run(
    config: ChronicleConfig,
    *,
    job_name: str,
) -> dict[str, Any] | None:
    with open_connection(config) as connection:
        row = connection.execute(
            """
            SELECT *
            FROM automation_runs
            WHERE job_name = ?
            ORDER BY started_at_utc DESC
            LIMIT 1
            """,
            (job_name,),
        ).fetchone()
    if not row:
        return None
    payload = dict(row)
    payload["details"] = _load_json(row["details_json"])
    return payload


def start_backup_run(
    config: ChronicleConfig,
    *,
    target_root: str,
) -> str:
    run_id = str(uuid.uuid4())
    with open_connection(config) as connection, connection:
        connection.execute(
            """
            INSERT INTO backup_runs(
                id,
                started_at_utc,
                status,
                target_root
            )
            VALUES (?, ?, 'running', ?)
            """,
            (run_id, utc_now(), target_root),
        )
    return run_id


def finish_backup_run(
    config: ChronicleConfig,
    *,
    run_id: str,
    status: str,
    backup_path: str | None = None,
    manifest_path: str | None = None,
    db_sha256: str | None = None,
    artifact_files: int = 0,
    artifact_bytes: int = 0,
    restore_ok: bool | None = None,
    snapshot_id: str | None = None,
    restore_details: dict[str, Any] | None = None,
    error_text: str | None = None,
) -> None:
    with open_connection(config) as connection, connection:
        connection.execute(
            """
            UPDATE backup_runs
            SET finished_at_utc = ?,
                status = ?,
                backup_path = COALESCE(?, backup_path),
                manifest_path = COALESCE(?, manifest_path),
                db_sha256 = COALESCE(?, db_sha256),
                artifact_files = ?,
                artifact_bytes = ?,
                restore_ok = ?,
                snapshot_id = COALESCE(?, snapshot_id),
                restore_details_json = COALESCE(?, restore_details_json),
                error_text = ?
            WHERE id = ?
            """,
            (
                utc_now(),
                status,
                backup_path,
                manifest_path,
                db_sha256,
                artifact_files,
                artifact_bytes,
                None if restore_ok is None else int(restore_ok),
                snapshot_id,
                _json(restore_details) if restore_details else None,
                error_text,
                run_id,
            ),
        )


def fetch_latest_backup_run(
    config: ChronicleConfig,
    *,
    successful_only: bool = False,
) -> dict[str, Any] | None:
    with open_connection(config) as connection:
        row = connection.execute(
            """
            SELECT *
            FROM backup_runs
            WHERE (? = 0 OR status = 'ok')
            ORDER BY started_at_utc DESC
            LIMIT 1
            """,
            (1 if successful_only else 0,),
        ).fetchone()
    if not row:
        return None
    payload = dict(row)
    payload["restore_details"] = _load_json(row["restore_details_json"])
    return payload


def upsert_hook_event(
    config: ChronicleConfig,
    *,
    hook_type: str,
    dedupe_key: str,
    source_ref: str | None,
    status: str,
    payload: dict[str, Any] | None = None,
    event_id: str | None = None,
    snapshot_id: str | None = None,
) -> dict[str, Any]:
    with open_connection(config) as connection, connection:
        existing = connection.execute(
            """
            SELECT id, event_id, snapshot_id
            FROM hook_events
            WHERE hook_type = ? AND dedupe_key = ?
            LIMIT 1
            """,
            (hook_type, dedupe_key),
        ).fetchone()
        hook_id = existing["id"] if existing else str(uuid.uuid4())
        connection.execute(
            """
            INSERT INTO hook_events(
                id,
                hook_type,
                dedupe_key,
                triggered_at_utc,
                source_ref,
                status,
                payload_json,
                event_id,
                snapshot_id
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(hook_type, dedupe_key) DO UPDATE SET
                status = excluded.status,
                payload_json = COALESCE(excluded.payload_json, hook_events.payload_json),
                event_id = COALESCE(excluded.event_id, hook_events.event_id),
                snapshot_id = COALESCE(excluded.snapshot_id, hook_events.snapshot_id),
                source_ref = COALESCE(excluded.source_ref, hook_events.source_ref)
            """,
            (
                hook_id,
                hook_type,
                dedupe_key,
                utc_now(),
                source_ref,
                status,
                _json(payload) if payload else None,
                event_id,
                snapshot_id,
            ),
        )
        row = connection.execute(
            """
            SELECT *
            FROM hook_events
            WHERE id = ?
            LIMIT 1
            """,
            (hook_id,),
        ).fetchone()
    payload_row = dict(row)
    payload_row["payload"] = _load_json(row["payload_json"])
    return payload_row


def fetch_hook_event(
    config: ChronicleConfig,
    *,
    hook_type: str,
    dedupe_key: str,
) -> dict[str, Any] | None:
    with open_connection(config) as connection:
        row = connection.execute(
            """
            SELECT *
            FROM hook_events
            WHERE hook_type = ? AND dedupe_key = ?
            LIMIT 1
            """,
            (hook_type, dedupe_key),
        ).fetchone()
    if not row:
        return None
    payload = dict(row)
    payload["payload"] = _load_json(row["payload_json"])
    return payload


def fetch_latest_hook_event(
    config: ChronicleConfig,
    *,
    hook_type: str,
) -> dict[str, Any] | None:
    with open_connection(config) as connection:
        row = connection.execute(
            """
            SELECT *
            FROM hook_events
            WHERE hook_type = ?
            ORDER BY triggered_at_utc DESC
            LIMIT 1
            """,
            (hook_type,),
        ).fetchone()
    if not row:
        return None
    payload = dict(row)
    payload["payload"] = _load_json(row["payload_json"])
    return payload


def start_curation_run(
    config: ChronicleConfig,
    *,
    curation_type: str,
    run_key: str,
    model_name: str | None = None,
    prompt_sha256: str | None = None,
    payload: dict[str, Any] | None = None,
    stale_ttl_hours: float | int = DEFAULT_STALE_RUN_TTL_HOURS,
    supersede_finished: bool = False,
) -> tuple[str, bool]:
    """Claim the (curation_type, run_key) lease for a new run.

    A finished run normally keeps the key, so a repeat is a no-op. With
    supersede_finished the finished row stays as history under a moved key
    and a new run starts; a live running row still blocks.
    """
    run_id = str(uuid.uuid4())
    started_at = utc_now()
    started_dt = _parse_iso(started_at)
    # Read-then-write under the write lock: two claimers of one key serialise,
    # and the second sees the first's running row instead of racing its INSERT.
    with write_transaction(config) as connection:
        existing = connection.execute(
            """
            SELECT id, status, run_key, started_at_utc, payload_json
            FROM curation_runs
            WHERE curation_type = ? AND run_key = ?
            LIMIT 1
            """,
            (curation_type, run_key),
        ).fetchone()
        if existing:
            if existing["status"] == "running":
                if _is_stale_run(existing["started_at_utc"], now=started_dt, ttl_hours=stale_ttl_hours):
                    _retire_stale_curation_run(
                        connection,
                        existing,
                        marked_at_utc=started_at,
                        ttl_hours=stale_ttl_hours,
                        reason="stale running row exceeded TTL",
                        move_run_key=True,
                    )
                else:
                    return existing["id"], False
            elif existing["status"] == STALE_RUN_STATUS:
                _retire_stale_curation_run(
                    connection,
                    existing,
                    marked_at_utc=started_at,
                    ttl_hours=stale_ttl_hours,
                    reason="stale_failed row retired before new run",
                    move_run_key=True,
                )
            elif supersede_finished:
                _supersede_curation_run(connection, existing, marked_at_utc=started_at)
            else:
                return existing["id"], False
        connection.execute(
            """
            INSERT INTO curation_runs(
                id,
                curation_type,
                run_key,
                started_at_utc,
                status,
                model_name,
                prompt_sha256,
                payload_json
            )
            VALUES (?, ?, ?, ?, 'running', ?, ?, ?)
            """,
            (
                run_id,
                curation_type,
                run_key,
                started_at,
                model_name,
                prompt_sha256,
                _json(payload) if payload else None,
            ),
        )
    return run_id, True


def finish_curation_run(
    config: ChronicleConfig,
    *,
    run_id: str,
    status: str,
    payload: dict[str, Any] | None = None,
    artifact_id: str | None = None,
    event_id: str | None = None,
    notes: str | None = None,
) -> None:
    with open_connection(config) as connection, connection:
        connection.execute(
            """
            UPDATE curation_runs
            SET finished_at_utc = ?,
                status = ?,
                payload_json = COALESCE(?, payload_json),
                artifact_id = COALESCE(?, artifact_id),
                event_id = COALESCE(?, event_id),
                notes = COALESCE(?, notes)
            WHERE id = ?
            """,
            (
                utc_now(),
                status,
                _json(payload) if payload else None,
                artifact_id,
                event_id,
                notes,
                run_id,
            ),
        )


def fetch_curation_run(
    config: ChronicleConfig,
    *,
    curation_type: str,
    run_key: str,
) -> dict[str, Any] | None:
    with open_connection(config) as connection:
        row = connection.execute(
            """
            SELECT *
            FROM curation_runs
            WHERE curation_type = ? AND run_key = ?
            LIMIT 1
            """,
            (curation_type, run_key),
        ).fetchone()
    if not row:
        return None
    payload = dict(row)
    payload["payload"] = _load_json(row["payload_json"])
    return payload


def fetch_latest_curation_run(
    config: ChronicleConfig,
    *,
    curation_type: str,
) -> dict[str, Any] | None:
    with open_connection(config) as connection:
        row = connection.execute(
            """
            SELECT *
            FROM curation_runs
            WHERE curation_type = ?
            ORDER BY started_at_utc DESC
            LIMIT 1
            """,
            (curation_type,),
        ).fetchone()
    if not row:
        return None
    payload = dict(row)
    payload["payload"] = _load_json(row["payload_json"])
    return payload


def mark_stale_running_runs(
    config: ChronicleConfig,
    *,
    ttl_hours: float | int = DEFAULT_STALE_RUN_TTL_HOURS,
    dry_run: bool = False,
) -> dict[str, Any]:
    marked_at_utc = utc_now()
    now = _parse_iso(marked_at_utc)
    cutoff_started_before_utc = _utc_iso(now - _stale_ttl_delta(ttl_hours))
    automation_rows: list[dict[str, Any]] = []
    curation_rows: list[dict[str, Any]] = []

    with open_connection(config) as connection, connection:
        automation_candidates = connection.execute(
            """
            SELECT id, job_name, run_key, started_at_utc, details_json
            FROM automation_runs
            WHERE status = 'running'
            ORDER BY started_at_utc ASC, id ASC
            """
        ).fetchall()
        curation_candidates = connection.execute(
            """
            SELECT id, curation_type, run_key, started_at_utc, payload_json
            FROM curation_runs
            WHERE status = 'running'
            ORDER BY started_at_utc ASC, id ASC
            """
        ).fetchall()

        for row in automation_candidates:
            if not _is_stale_run(row["started_at_utc"], now=now, ttl_hours=ttl_hours):
                continue
            automation_rows.append(
                {
                    "id": row["id"],
                    "job_name": row["job_name"],
                    "run_key": row["run_key"],
                    "started_at_utc": row["started_at_utc"],
                    "age_hours": _run_age_hours(row["started_at_utc"], now=now),
                    "new_status": STALE_RUN_STATUS,
                }
            )
            if dry_run:
                continue
            _retire_stale_automation_run(
                connection,
                row,
                marked_at_utc=marked_at_utc,
                ttl_hours=ttl_hours,
                reason="repaired stale running row",
                move_run_key=False,
            )

        for row in curation_candidates:
            if not _is_stale_run(row["started_at_utc"], now=now, ttl_hours=ttl_hours):
                continue
            curation_rows.append(
                {
                    "id": row["id"],
                    "curation_type": row["curation_type"],
                    "run_key": row["run_key"],
                    "started_at_utc": row["started_at_utc"],
                    "age_hours": _run_age_hours(row["started_at_utc"], now=now),
                    "new_status": STALE_RUN_STATUS,
                }
            )
            if dry_run:
                continue
            _retire_stale_curation_run(
                connection,
                row,
                marked_at_utc=marked_at_utc,
                ttl_hours=ttl_hours,
                reason="repaired stale running row",
                move_run_key=False,
            )

    stale_count = len(automation_rows) + len(curation_rows)
    return {
        "dry_run": dry_run,
        "ttl_hours": ttl_hours,
        "cutoff_started_before_utc": cutoff_started_before_utc,
        "marked_at_utc": marked_at_utc,
        "stale_count": stale_count,
        "updated_count": 0 if dry_run else stale_count,
        "automation_runs": {
            "stale_count": len(automation_rows),
            "updated_count": 0 if dry_run else len(automation_rows),
            "rows": automation_rows,
        },
        "curation_runs": {
            "stale_count": len(curation_rows),
            "updated_count": 0 if dry_run else len(curation_rows),
            "rows": curation_rows,
        },
    }


def link_event_external_ref(
    config: ChronicleConfig,
    *,
    event_id: str,
    ref_type: str,
    ref_value: str,
    metadata: dict[str, Any] | None = None,
) -> str:
    ref_id = str(uuid.uuid4())
    with open_connection(config) as connection, connection:
        existing = connection.execute(
            """
            SELECT id
            FROM event_external_refs
            WHERE ref_type = ? AND ref_value = ?
            LIMIT 1
            """,
            (ref_type, ref_value),
        ).fetchone()
        if existing:
            ref_id = existing["id"]
        connection.execute(
            """
            INSERT INTO event_external_refs(
                id,
                event_id,
                ref_type,
                ref_value,
                metadata_json,
                created_at_utc
            )
            VALUES (?, ?, ?, ?, ?, ?)
            ON CONFLICT(ref_type, ref_value) DO UPDATE SET
                event_id = excluded.event_id,
                metadata_json = COALESCE(excluded.metadata_json, event_external_refs.metadata_json)
            """,
            (ref_id, event_id, ref_type, ref_value, _json(metadata) if metadata else None, utc_now()),
        )
    return ref_id


def has_snapshot_for_local_date(
    config: ChronicleConfig,
    *,
    domain: str,
    local_date: str,
) -> bool:
    with open_connection(config) as connection:
        row = connection.execute(
            """
            SELECT id
            FROM snapshots
            WHERE domain = ?
              AND substr(captured_at_local, 1, 10) = ?
            LIMIT 1
            """,
            (domain, local_date),
        ).fetchone()
    return row is not None


# A snapshot payload embeds the ledger and source excerpts as they stood at
# capture time. Those keys are most of a snapshot, and they answer questions
# that the live tools answer better and more currently.
# Replaying them verbatim made a two-snapshot state_at call 62 KB — enough to
# crowd out an agent's working context for an archaeology lookup.
_SNAPSHOT_BULK_KEYS = ("recent_ledger", "source_excerpts")


def digest_snapshot(payload: dict[str, Any]) -> dict[str, Any]:
    """Drop a snapshot's embedded bulk, keeping a count of what was left out."""
    digest = {key: value for key, value in payload.items() if key not in _SNAPSHOT_BULK_KEYS}
    omitted = {
        key: (len(payload[key]) if isinstance(payload[key], (list, dict)) else 1)
        for key in _SNAPSHOT_BULK_KEYS
        if payload.get(key)
    }
    if omitted:
        digest["omitted"] = {
            "counts": omitted,
            "hint": (
                "Snapshot-time copies of the ledger and semantic recall. Pass "
                'detail="full" for the stored payload, or use recent_events / '
                "query_memory for current data."
            ),
        }
    return digest


def timeline_state(
    config: ChronicleConfig,
    *,
    target: datetime,
    domain: str | None = None,
    window_hours: int = 6,
    limit: int = 3,
    visibility: str = "default",
    detail: str = "digest",
    as_of: bool = False,
) -> dict[str, Any]:
    """Snapshots and events around *target*, or, *as_of*, what Chronicle knew at *target*.

    Around: the nearest snapshots and the events within the window on either
    side. As of: snapshots taken by then, events of the window before it that
    the server had received by then (their first observation), and the facts
    that were current then, retired since or not. As of compares to the
    millisecond, and hides the facts of quarantined events as it hides the events.
    """
    if detail not in ("digest", "full"):
        raise ValueError(f"detail must be 'digest' or 'full', got {detail!r}")
    resolved_visibility = _normalize_event_visibility(visibility)
    target_utc = _utc_stamp(target)
    snapshot_sql, snapshot_params = config.identities.scope(domain=domain).where(
        domain="domain", project="NULL", task="NULL")
    scope_sql, scope_params = _event_scope(config, domain=domain)
    if as_of:
        # julianday keeps milliseconds, which unixepoch drops.
        snapshot_sql += " AND julianday(captured_at_utc) <= julianday(?)"
        snapshot_params = (*snapshot_params, target_utc)
        # Received by then: the first observation or, for a legacy import, the
        # commit of its import run, whichever came first; a run counts from the
        # next second, since its time is floored to one.
        window_sql = """julianday(e.occurred_at_utc) BETWEEN julianday(?) - ? / 24.0 AND julianday(?)
              AND (SELECT MIN(received) FROM (
                  SELECT julianday(ob.recorded_at_utc) AS received FROM event_observations AS ob
                  WHERE ob.event_id = e.id
                  UNION ALL
                  SELECT julianday(r.finished_at_utc) + 1 / 86400.0 FROM ingest_runs AS r
                  WHERE e.source_kind = 'legacy_jsonl' AND r.adapter = 'legacy_ledger'
                    AND r.status = 'completed' AND r.source_hash = e.source_hash)
              ) <= julianday(?)"""
        window_params: tuple[Any, ...] = (target_utc, window_hours, target_utc, target_utc)
    else:
        window_sql = "ABS(unixepoch(e.occurred_at_utc) - unixepoch(?)) <= ?"
        window_params = (target_utc, window_hours * 3600)

    with open_connection(config) as connection:
        snapshot_rows = connection.execute(
            """
            SELECT
                id,
                captured_at_utc,
                payload_json,
                ABS(unixepoch(captured_at_utc) - unixepoch(?)) AS delta_seconds
            FROM snapshots
            WHERE """ + snapshot_sql + """
            ORDER BY delta_seconds ASC
            LIMIT ?
            """,
            (target_utc, *snapshot_params, limit),
        ).fetchall()
        event_rows = connection.execute(
            """
            SELECT
                e.id,
                e.occurred_at_utc,
                e.actor,
                e.category,
                e.entity_id,
                e.text,
                e.why,
                e.domain,
                e.project,
                e.task_id,
                e.visibility,
                e.payload_json
            FROM events AS e
            WHERE (? = 'raw' OR e.visibility != 'raw_only')
              AND """ + window_sql + """
              AND """ + scope_sql + """
            ORDER BY e.occurred_at_utc ASC
            """,
            (resolved_visibility, *window_params, *scope_params),
        ).fetchall()
        fact_rows = _facts_as_of(connection, config, target_utc, domain, resolved_visibility) if as_of else []
        snapshot_payloads = [
            _snapshot_row_to_entry(connection, row, visibility=resolved_visibility) for row in snapshot_rows
        ]

    snapshots: list[dict[str, Any]] = []
    for row, payload in zip(snapshot_rows, snapshot_payloads):
        payload["delta_seconds"] = int(row["delta_seconds"])
        snapshots.append(payload if detail == "full" else digest_snapshot(payload))

    payload = {
        "target_utc": target_utc,
        "target_local": target.astimezone(ZoneInfo(config.timezone)).isoformat(timespec="seconds"),
        "domain": domain,
        "mode": "as_of" if as_of else "around",
        "nearest_snapshots": snapshots,
        "events": [_event_row_to_entry(row) for row in event_rows],
    }
    if as_of:
        payload["facts"] = fact_rows
    return payload


def _utc_stamp(moment: datetime) -> str:
    """*moment* in UTC, to the second, or to the millisecond when it has a fraction (rounded down)."""
    moment = moment.astimezone(timezone.utc)
    if moment.microsecond // 1000:
        return moment.strftime("%Y-%m-%dT%H:%M:%S.") + f"{moment.microsecond // 1000:03d}Z"
    return moment.strftime("%Y-%m-%dT%H:%M:%SZ")


FACTS_AS_OF_LIMIT = 50


def _facts_as_of(connection: sqlite3.Connection, config: ChronicleConfig, target_utc: str,
                 domain: str | None, visibility: str = "default") -> list[dict[str, Any]]:
    """The facts current at *target_utc*: recorded by then and not yet retired, newest first.

    Outside the raw visibility, the fact of a quarantined event is hidden with it.
    """
    scope_sql, scope_params = config.identities.scope(domain=domain).where(
        domain="domain", project="project", task="task_id")
    rows = connection.execute(
        """SELECT id, domain, project, task_id, slot_key, value_key, kind, attributed_to,
                  recorded_at_utc, expired_at_utc
           FROM facts AS f
           WHERE status NOT IN ('redacted', 'purged') AND """ + scope_sql + """
             AND julianday(recorded_at_utc) <= julianday(?)
             AND (expired_at_utc IS NULL OR julianday(expired_at_utc) > julianday(?))
             AND (? = 'raw' OR NOT EXISTS (
                 SELECT 1 FROM events AS fe
                 WHERE fe.id = f.event_id AND fe.visibility = 'raw_only'))
           ORDER BY recorded_at_utc DESC, row_id DESC
           LIMIT ?""",
        (*scope_params, target_utc, target_utc, visibility, FACTS_AS_OF_LIMIT),
    ).fetchall()
    facts = []
    for row in rows:
        facts.append({
            "id": row["id"], "domain": row["domain"], "project": row["project"], "task_id": row["task_id"],
            "slot": row["slot_key"], "value": row["value_key"],
            "kind": row["kind"], "agent": row["attributed_to"],
            "recorded_at_utc": row["recorded_at_utc"], "retired_at_utc": row["expired_at_utc"],
        })
    return facts


def set_event_memory_guard(connection: sqlite3.Connection, event_id: str, memory_guard: dict[str, Any] | None) -> bool:
    """Replace an event's memory guard, and the visibility it sets, within the caller's transaction."""
    row = connection.execute("SELECT payload_json FROM events WHERE id = ? LIMIT 1", (event_id,)).fetchone()
    if not row:
        return False
    event_payload = _load_json(row["payload_json"])
    if memory_guard is None:
        event_payload.pop("memory_guard", None)
    else:
        event_payload["memory_guard"] = memory_guard
    connection.execute(
        "UPDATE events SET payload_json = ?, visibility = ? WHERE id = ?",
        (_json(event_payload), guard_visibility(memory_guard), event_id),
    )
    return True


def update_event_memory_guard(
    config: ChronicleConfig,
    *,
    event_id: str,
    memory_guard: dict[str, Any],
) -> bool:
    with open_connection(config) as connection, connection:
        return set_event_memory_guard(connection, event_id, memory_guard)


# ==========================================================================
# v8 — entity_aliases + event content-hash dedup.
# Added in migration 0008; helpers below are the DB surface used by
# service.py. Callers pass a normalized alias_key; the DB only enforces the
# uniqueness of active aliases.
# ==========================================================================


def _entity_alias_row_to_entry(row: sqlite3.Row) -> dict[str, Any]:
    return {
        "id": row["id"],
        "canonical_entity_id": row["canonical_entity_id"],
        "entity_type": row["entity_type"],
        "domain": row["domain"],
        "alias_text": row["alias_text"],
        "alias_key": row["alias_key"],
        "alias_key_kind": row["alias_key_kind"],
        "confidence": row["confidence"],
        "status": row["status"],
        "source": row["source"],
        "source_refs": json.loads(row["source_refs_json"] or "[]"),
        "created_at_utc": row["created_at_utc"],
        "updated_at_utc": row["updated_at_utc"],
    }


def find_entity_alias_by_key(
    config: ChronicleConfig,
    *,
    alias_key: str,
    entity_type: str,
    domain: str = "global",
    include_inactive: bool = False,
) -> dict[str, Any] | None:
    with open_connection(config) as connection:
        sql = (
            "SELECT * FROM entity_aliases "
            "WHERE alias_key = ? AND entity_type = ? AND domain = ?"
        )
        params: tuple[Any, ...] = (alias_key, entity_type, domain)
        if not include_inactive:
            sql += " AND status = 'active'"
        sql += " LIMIT 1"
        row = connection.execute(sql, params).fetchone()
    return _entity_alias_row_to_entry(row) if row else None


def list_entity_aliases(
    config: ChronicleConfig,
    *,
    canonical_entity_id: str | None = None,
    entity_type: str | None = None,
    domain: str | None = None,
    status: str | None = "active",
    limit: int = 200,
) -> list[dict[str, Any]]:
    clauses: list[str] = []
    params: list[Any] = []
    if canonical_entity_id is not None:
        clauses.append("canonical_entity_id = ?")
        params.append(canonical_entity_id)
    if entity_type is not None:
        clauses.append("entity_type = ?")
        params.append(entity_type)
    if domain is not None:
        clauses.append("domain = ?")
        params.append(domain)
    if status is not None:
        clauses.append("status = ?")
        params.append(status)
    where = ("WHERE " + " AND ".join(clauses)) if clauses else ""
    sql = (
        f"SELECT * FROM entity_aliases {where} "
        "ORDER BY updated_at_utc DESC LIMIT ?"
    )
    params.append(int(limit))
    with open_connection(config) as connection:
        rows = connection.execute(sql, params).fetchall()
    return [_entity_alias_row_to_entry(row) for row in rows]


def add_entity_alias(
    config: ChronicleConfig,
    *,
    canonical_entity_id: str,
    entity_type: str,
    alias_text: str,
    alias_key: str,
    domain: str = "global",
    alias_key_kind: str | None = None,
    confidence: float = 1.0,
    source: str | None = "manual",
    source_refs: list[dict[str, Any]] | None = None,
    dry_run: bool = False,
) -> dict[str, Any]:
    """Insert (or report existing) an entity alias row.

    Returns a dict with keys ``action`` ("inserted" | "exists" | "dry_run"),
    ``alias`` (the row), and ``conflict`` (existing row if an active alias
    with the same key was already present).
    """
    now = utc_now()
    with open_connection(config) as connection, connection:
        entity_row = connection.execute(
            "SELECT id, status, entity_type FROM normalized_entities WHERE id = ? LIMIT 1",
            (canonical_entity_id,),
        ).fetchone()
        if not entity_row:
            raise ValueError(
                f"canonical_entity_id '{canonical_entity_id}' not found in normalized_entities"
            )
        if entity_row["status"] != "active":
            raise ValueError(
                f"canonical entity '{canonical_entity_id}' is not active "
                f"(status={entity_row['status']}); aliases require an active parent"
            )
        if entity_row["entity_type"] != entity_type:
            raise ValueError(
                f"entity_type mismatch: alias requests '{entity_type}' but "
                f"canonical entity '{canonical_entity_id}' is of type '{entity_row['entity_type']}'"
            )

        existing_row = connection.execute(
            "SELECT * FROM entity_aliases "
            "WHERE domain = ? AND entity_type = ? AND alias_key = ? AND status = 'active' "
            "LIMIT 1",
            (domain, entity_type, alias_key),
        ).fetchone()
        existing = _entity_alias_row_to_entry(existing_row) if existing_row else None

        if existing is not None:
            if existing["canonical_entity_id"] == canonical_entity_id:
                return {"action": "exists", "alias": existing, "conflict": None}
            return {"action": "exists", "alias": existing, "conflict": existing}

        if dry_run:
            return {
                "action": "dry_run",
                "alias": {
                    "canonical_entity_id": canonical_entity_id,
                    "entity_type": entity_type,
                    "domain": domain,
                    "alias_text": alias_text,
                    "alias_key": alias_key,
                    "alias_key_kind": alias_key_kind,
                    "confidence": confidence,
                    "status": "active",
                    "source": source,
                    "source_refs": source_refs or [],
                    "created_at_utc": now,
                    "updated_at_utc": now,
                },
                "conflict": None,
            }

        try:
            cursor = connection.execute(
                """
                INSERT INTO entity_aliases(
                    canonical_entity_id,
                    entity_type,
                    domain,
                    alias_text,
                    alias_key,
                    alias_key_kind,
                    confidence,
                    status,
                    source,
                    source_refs_json,
                    created_at_utc,
                    updated_at_utc
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, 'active', ?, ?, ?, ?)
                """,
                (
                    canonical_entity_id,
                    entity_type,
                    domain,
                    alias_text,
                    alias_key,
                    alias_key_kind,
                    float(confidence),
                    source,
                    _json(source_refs or []),
                    now,
                    now,
                ),
            )
        except sqlite3.IntegrityError:
            # Race with another writer holding the partial-unique index.
            # Re-read the winner and return it in the normal 'exists' shape
            # so callers never see raw sqlite3 exceptions.
            losing_row = connection.execute(
                "SELECT * FROM entity_aliases "
                "WHERE domain = ? AND entity_type = ? AND alias_key = ? AND status = 'active' "
                "LIMIT 1",
                (domain, entity_type, alias_key),
            ).fetchone()
            if not losing_row:
                raise  # impossible in practice, but don't swallow real errors
            winner = _entity_alias_row_to_entry(losing_row)
            if winner["canonical_entity_id"] == canonical_entity_id:
                return {"action": "exists", "alias": winner, "conflict": None}
            return {"action": "exists", "alias": winner, "conflict": winner}

        new_id = cursor.lastrowid
        row = connection.execute(
            "SELECT * FROM entity_aliases WHERE id = ? LIMIT 1",
            (new_id,),
        ).fetchone()
    return {"action": "inserted", "alias": _entity_alias_row_to_entry(row), "conflict": None}


def set_entity_alias_status(
    config: ChronicleConfig,
    *,
    alias_id: int,
    status: str,
) -> dict[str, Any] | None:
    if status not in {"active", "inactive", "rejected"}:
        raise ValueError(f"invalid alias status: {status}")
    now = utc_now()
    with open_connection(config) as connection, connection:
        connection.execute(
            "UPDATE entity_aliases SET status = ?, updated_at_utc = ? WHERE id = ?",
            (status, now, alias_id),
        )
        row = connection.execute(
            "SELECT * FROM entity_aliases WHERE id = ? LIMIT 1",
            (alias_id,),
        ).fetchone()
    return _entity_alias_row_to_entry(row) if row else None


def merge_normalized_entities(
    config: ChronicleConfig,
    *,
    source_entity_id: str,
    target_entity_id: str,
    reason: str,
    actor: str | None = None,
    dry_run: bool = False,
) -> dict[str, Any]:
    """Merge two normalized_entities rows.

    - Re-points entity_aliases.canonical_entity_id from source to target.
    - Merges source's aliases_json + source_refs_json into target.
    - Marks source row status='inactive' and stores a pointer in its
      metadata_json ({"merged_into": target_entity_id, "reason": reason}).

    relations/events use the v7 ``entities`` table, which is a separate layer;
    they are intentionally left untouched. If callers later need to also merge
    the truth layer, that lives in a Phase 2 concern.
    """
    if source_entity_id == target_entity_id:
        raise ValueError("source and target must differ")

    now = utc_now()
    with open_connection(config) as connection, connection:
        src = connection.execute(
            "SELECT * FROM normalized_entities WHERE id = ? LIMIT 1",
            (source_entity_id,),
        ).fetchone()
        tgt = connection.execute(
            "SELECT * FROM normalized_entities WHERE id = ? LIMIT 1",
            (target_entity_id,),
        ).fetchone()
        if src is None:
            raise ValueError(f"source normalized entity '{source_entity_id}' not found")
        if tgt is None:
            raise ValueError(f"target normalized entity '{target_entity_id}' not found")
        if src["entity_type"] != tgt["entity_type"]:
            raise ValueError(
                f"cannot merge across entity types: source is '{src['entity_type']}' "
                f"but target is '{tgt['entity_type']}'"
            )
        if src["status"] != "active":
            raise ValueError(
                f"source normalized entity '{source_entity_id}' is not active "
                f"(status={src['status']}); nothing to merge"
            )
        if tgt["status"] != "active":
            raise ValueError(
                f"target normalized entity '{target_entity_id}' is not active "
                f"(status={tgt['status']}); cannot merge into an inactive entity"
            )

        src_aliases = json.loads(src["aliases_json"] or "[]")
        tgt_aliases = json.loads(tgt["aliases_json"] or "[]")
        merged_aliases = sorted({*tgt_aliases, *src_aliases, src["canonical_name"]}, key=str.casefold)

        src_refs = json.loads(src["source_refs_json"] or "[]")
        tgt_refs = json.loads(tgt["source_refs_json"] or "[]")
        merged_refs = tgt_refs + [item for item in src_refs if item not in tgt_refs]

        alias_count = connection.execute(
            "SELECT COUNT(*) FROM entity_aliases WHERE canonical_entity_id = ?",
            (source_entity_id,),
        ).fetchone()[0]

        summary: dict[str, Any] = {
            "source_entity_id": source_entity_id,
            "target_entity_id": target_entity_id,
            "aliases_repointed": int(alias_count),
            "merged_aliases": merged_aliases,
            "merged_source_refs_count": len(merged_refs),
            "status_change": "inactive",
            "reason": reason,
            "actor": actor,
            "dry_run": dry_run,
            "timestamp_utc": now,
        }

        if dry_run:
            return summary

        connection.execute(
            "UPDATE entity_aliases SET canonical_entity_id = ?, updated_at_utc = ? "
            "WHERE canonical_entity_id = ?",
            (target_entity_id, now, source_entity_id),
        )

        src_metadata = _load_json(src["metadata_json"])
        src_metadata.update(
            {
                "merged_into": target_entity_id,
                "merged_reason": reason,
                "merged_actor": actor,
                "merged_at_utc": now,
            }
        )
        connection.execute(
            """
            UPDATE normalized_entities
            SET status = 'inactive',
                metadata_json = ?,
                updated_at_utc = ?
            WHERE id = ?
            """,
            (_json(src_metadata), now, source_entity_id),
        )

        connection.execute(
            """
            UPDATE normalized_entities
            SET aliases_json = ?,
                source_refs_json = ?,
                updated_at_utc = ?
            WHERE id = ?
            """,
            (_json(merged_aliases), _json(merged_refs), now, target_entity_id),
        )

        return summary


def find_event_by_content_hash_recent(
    config: ChronicleConfig,
    *,
    content_hash: str,
    window_hours: int = 24,
    now: datetime | None = None,
    connection: sqlite3.Connection | None = None,
) -> dict[str, Any] | None:
    """Look up a recent event by its v8 content_hash.

    Window filters on ``occurred_at_utc`` — the event-time axis. This matches
    the Chronicle model where both ``occurred_at_utc`` and ``recorded_at_utc``
    are caller-controlled and typically equal; a dedicated wall-clock
    "inserted_at" column would be a Phase 2 addition.

    Callers that need the lookup inside a write transaction (to close the
    TOCTOU gap between find and insert) should pass an open ``connection``.
    """
    if not content_hash:
        return None
    current = now or datetime.now(timezone.utc)
    threshold = current - timedelta(hours=int(window_hours))
    threshold_iso = threshold.strftime("%Y-%m-%dT%H:%M:%SZ")
    sql = """
            SELECT id, occurred_at_utc, recorded_at_utc, event_type, category,
                   entity_type, entity_id, project, text, actor, content_hash
            FROM events
            WHERE content_hash = ? AND occurred_at_utc >= ?
            ORDER BY occurred_at_utc DESC
            LIMIT 1
    """
    params = (content_hash, threshold_iso)
    if connection is not None:
        row = connection.execute(sql, params).fetchone()
    else:
        with open_connection(config) as new_conn:
            row = new_conn.execute(sql, params).fetchone()
    return dict(row) if row else None


def entity_alias_stats(
    config: ChronicleConfig,
    *,
    domain: str | None = None,
) -> dict[str, Any]:
    """Count aliases by status + top fragmentation candidates.

    Returns a dict that the MCP tool `entity_resolution_report` reuses.
    """
    with open_connection(config) as connection:
        alias_total = connection.execute(
            "SELECT COUNT(*) FROM entity_aliases "
            + ("WHERE domain = ?" if domain else ""),
            ((domain,) if domain else ()),
        ).fetchone()[0]
        alias_active = connection.execute(
            "SELECT COUNT(*) FROM entity_aliases WHERE status = 'active'"
            + (" AND domain = ?" if domain else ""),
            ((domain,) if domain else ()),
        ).fetchone()[0]
        alias_inactive = connection.execute(
            "SELECT COUNT(*) FROM entity_aliases WHERE status = 'inactive'"
            + (" AND domain = ?" if domain else ""),
            ((domain,) if domain else ()),
        ).fetchone()[0]
        entity_total = connection.execute(
            "SELECT COUNT(*) FROM normalized_entities"
        ).fetchone()[0]
        entity_active = connection.execute(
            "SELECT COUNT(*) FROM normalized_entities WHERE status = 'active'"
        ).fetchone()[0]
        # Fragmentation candidates: normalized entities grouped by
        # lowercase(canonical_name) whose group has >1 active rows.
        frag_rows = connection.execute(
            """
            SELECT LOWER(canonical_name) AS bucket,
                   COUNT(*) AS row_count,
                   GROUP_CONCAT(id, '|') AS ids,
                   GROUP_CONCAT(canonical_name, '|') AS names,
                   GROUP_CONCAT(entity_type, '|') AS types
            FROM normalized_entities
            WHERE status = 'active'
            GROUP BY bucket
            HAVING COUNT(*) > 1
            ORDER BY COUNT(*) DESC
            LIMIT 20
            """
        ).fetchall()
        candidates = [
            {
                "bucket": row["bucket"],
                "row_count": row["row_count"],
                "ids": (row["ids"] or "").split("|"),
                "names": (row["names"] or "").split("|"),
                "entity_types": (row["types"] or "").split("|"),
            }
            for row in frag_rows
        ]
    return {
        "domain": domain,
        "normalized_entities_total": entity_total,
        "normalized_entities_active": entity_active,
        "aliases_total": alias_total,
        "aliases_active": alias_active,
        "aliases_inactive": alias_inactive,
        "coverage_pct": (
            round(100.0 * alias_active / entity_active, 1) if entity_active else 0.0
        ),
        "fragmentation_candidates": candidates,
    }


# ---------------------------------------------------------------------------
# Event embeddings
# ---------------------------------------------------------------------------


def store_event_embedding(
    config: ChronicleConfig,
    event_id: str,
    vector: list[float],
    model_key: str,
    dim: int,
    *,
    connection: sqlite3.Connection | None = None,
    replace: bool = True,
) -> None:
    """Store the vector of *event_id* under *model_key*.

    Packs *vector* as a float32 BLOB into event_vectors. Storing again for the
    same event and key replaces the row, or with ``replace=False`` keeps the
    stored one; other keys are kept.
    """
    from .embeddings import FLOAT32_MAX, pack_vector  # local import avoids circular at module load

    # abs(x) <= FLOAT32_MAX also rejects NaN and infinities.
    if len(vector) != dim or not vector or not all(abs(x) <= FLOAT32_MAX for x in vector) or not any(vector):
        raise ValueError("Embedding must have the declared dimension and nonzero float32 values")

    blob = pack_vector(vector)
    now = utc_now()

    def _persist(active_connection: sqlite3.Connection) -> None:
        active_connection.execute(
            """
            INSERT INTO event_vectors(event_id, model_key, dim, vector, created_at_utc)
            VALUES (?, ?, ?, ?, ?)
            ON CONFLICT(event_id, model_key) DO """ + ("""UPDATE SET
                dim            = excluded.dim,
                vector         = excluded.vector,
                created_at_utc = excluded.created_at_utc""" if replace else "NOTHING") + """
            """,
            (event_id, model_key, dim, blob, now),
        )

    if connection is not None:
        _persist(connection)
        return
    with open_connection(config) as scoped_connection, scoped_connection:
        _persist(scoped_connection)


def fetch_all_event_embeddings(
    config: ChronicleConfig,
    *,
    model_key: str | None = None,
) -> list[tuple[str, list[float]]]:
    """Return (event_id, vector) pairs of one index, the active profile's by default."""
    from .embeddings import active_profile, unpack_vector  # local import

    with open_connection(config) as connection:
        rows = connection.execute(
            "SELECT event_id, vector FROM event_vectors WHERE model_key = ?",
            (model_key or active_profile().key,),
        ).fetchall()
    return [(row["event_id"], unpack_vector(row["vector"])) for row in rows]


def fetch_event_ids_without_embedding(
    config: ChronicleConfig, *, model_key: str | None = None, dim: int | None = None
) -> list[str]:
    """Events the index of ``model_key`` (the active profile's by default) lacks or holds malformed.

    With ``dim``, the model's current dimension, a vector of another dimension
    counts as missing too.
    """
    from .embeddings import active_profile

    with open_connection(config) as connection:
        rows = connection.execute(
            """
            SELECT e.id
            FROM events AS e
            LEFT JOIN event_vectors AS ev ON ev.event_id = e.id AND ev.model_key = ?
            WHERE ev.event_id IS NULL OR length(ev.vector) != ev.dim * 4 OR ev.dim != coalesce(?, ev.dim)
            ORDER BY e.occurred_at_utc DESC
            """, (model_key or active_profile().key, dim),
        ).fetchall()
    return [row["id"] for row in rows]
