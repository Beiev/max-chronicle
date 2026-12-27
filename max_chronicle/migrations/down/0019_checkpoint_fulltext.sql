-- Revert 0019: back to schema v18, as v0.33 reads it (`chronicle migrate --revert 19`).
--
-- The index goes back to `text` and `why`. It is built from `events`, which
-- 0019 did not touch, so nothing written since is lost.
-- The runner removes version 19 from schema_migrations and sets user_version.

DROP TRIGGER IF EXISTS events_ai;
DROP TRIGGER IF EXISTS events_ad;
DROP TRIGGER IF EXISTS events_au;
DROP TABLE IF EXISTS events_fts;

CREATE VIRTUAL TABLE events_fts USING fts5(
    event_id UNINDEXED,
    text,
    why,
    tokenize = 'unicode61'
);

INSERT INTO events_fts(rowid, event_id, text, why)
SELECT
    rowid,
    id,
    replace(replace(text, 'ё', 'е'), 'Ё', 'Е'),
    replace(replace(COALESCE(why, ''), 'ё', 'е'), 'Ё', 'Е')
FROM events;

CREATE TRIGGER events_ai AFTER INSERT ON events BEGIN
    INSERT INTO events_fts(rowid, event_id, text, why)
    VALUES (
    new.rowid,
    new.id,
    replace(replace(new.text, 'ё', 'е'), 'Ё', 'Е'),
    replace(replace(COALESCE(new.why, ''), 'ё', 'е'), 'Ё', 'Е')
    );
END;

CREATE TRIGGER events_ad AFTER DELETE ON events BEGIN
    DELETE FROM events_fts WHERE rowid = old.rowid;
END;

CREATE TRIGGER events_au AFTER UPDATE ON events BEGIN
    DELETE FROM events_fts WHERE rowid = old.rowid;
    INSERT INTO events_fts(rowid, event_id, text, why)
    VALUES (
    new.rowid,
    new.id,
    replace(replace(new.text, 'ё', 'е'), 'Ё', 'Е'),
    replace(replace(COALESCE(new.why, ''), 'ё', 'е'), 'Ё', 'Е')
    );
END;
