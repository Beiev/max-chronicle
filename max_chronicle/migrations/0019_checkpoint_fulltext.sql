-- 0019: the full-text index reads checkpoints (0.34).
--
-- A checkpoint holds what was done, how it was checked, what is open and what
-- comes next: more than half of what agents write. The index held only `text`
-- and `why`, so none of it could be found by its words. The new column holds
-- every string of the checkpoint, folded like the others (0011).

DROP TRIGGER IF EXISTS events_ai;
DROP TRIGGER IF EXISTS events_ad;
DROP TRIGGER IF EXISTS events_au;
DROP TABLE IF EXISTS events_fts;

CREATE VIRTUAL TABLE events_fts USING fts5(
    event_id UNINDEXED,
    text,
    why,
    checkpoint,
    tokenize = 'unicode61'
);

INSERT INTO events_fts(rowid, event_id, text, why, checkpoint)
SELECT
    rowid,
    id,
    replace(replace(text, 'ё', 'е'), 'Ё', 'Е'),
    replace(replace(COALESCE(why, ''), 'ё', 'е'), 'Ё', 'Е'),
    replace(replace(COALESCE((
        SELECT group_concat(value, ' ') FROM json_tree(payload_json, '$.checkpoint') WHERE type = 'text'
    ), ''), 'ё', 'е'), 'Ё', 'Е')
FROM events;

CREATE TRIGGER events_ai AFTER INSERT ON events BEGIN
    INSERT INTO events_fts(rowid, event_id, text, why, checkpoint)
    VALUES (
    new.rowid,
    new.id,
    replace(replace(new.text, 'ё', 'е'), 'Ё', 'Е'),
    replace(replace(COALESCE(new.why, ''), 'ё', 'е'), 'Ё', 'Е'),
    replace(replace(COALESCE((
        SELECT group_concat(value, ' ') FROM json_tree(new.payload_json, '$.checkpoint') WHERE type = 'text'
    ), ''), 'ё', 'е'), 'Ё', 'Е')
    );
END;

CREATE TRIGGER events_ad AFTER DELETE ON events BEGIN
    DELETE FROM events_fts WHERE rowid = old.rowid;
END;

CREATE TRIGGER events_au AFTER UPDATE ON events BEGIN
    DELETE FROM events_fts WHERE rowid = old.rowid;
    INSERT INTO events_fts(rowid, event_id, text, why, checkpoint)
    VALUES (
    new.rowid,
    new.id,
    replace(replace(new.text, 'ё', 'е'), 'Ё', 'Е'),
    replace(replace(COALESCE(new.why, ''), 'ё', 'е'), 'Ё', 'Е'),
    replace(replace(COALESCE((
        SELECT group_concat(value, ' ') FROM json_tree(new.payload_json, '$.checkpoint') WHERE type = 'text'
    ), ''), 'ё', 'е'), 'Ё', 'Е')
    );
END;
