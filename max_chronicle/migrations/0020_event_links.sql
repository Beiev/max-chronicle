-- 0020: links between records (0.35).
--
-- What a record rests on (`because_of`) and what it puts out of date
-- (`replaces`), as its author named them. to_target is event:<id>, fact:<id>
-- or note:<id>. The names an author gave stay in the observation's payload, so
-- a database that went back to v19 and forward again gets its links back.

CREATE TABLE event_links (
    from_event_id TEXT NOT NULL REFERENCES events(id) ON DELETE CASCADE,
    relation TEXT NOT NULL CHECK(relation IN ('because_of', 'replaces')),
    to_target TEXT NOT NULL,
    observation_id TEXT NOT NULL,
    recorded_at_utc TEXT NOT NULL,
    PRIMARY KEY (from_event_id, relation, to_target)
) STRICT, WITHOUT ROWID;

CREATE INDEX idx_event_links_to ON event_links(to_target, relation);

INSERT OR IGNORE INTO event_links(from_event_id, relation, to_target, observation_id, recorded_at_utc)
SELECT o.event_id, 'because_of', named.value, o.id, o.recorded_at_utc
FROM event_observations o, json_each(o.payload_json, '$.because_of') AS named
WHERE json_type(o.payload_json, '$.because_of') = 'array' AND named.type = 'text'
UNION ALL
SELECT o.event_id, 'replaces', named.value, o.id, o.recorded_at_utc
FROM event_observations o, json_each(o.payload_json, '$.replaces') AS named
WHERE json_type(o.payload_json, '$.replaces') = 'array' AND named.type = 'text';
