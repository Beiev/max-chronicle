-- Revert 0020: back to schema v19, as v0.34 reads it (`chronicle migrate --revert 20`).
--
-- Nothing is lost: the observation that made a link keeps it in its payload,
-- and applying 0020 again reads the links back from there.
-- The runner removes version 20 from schema_migrations and sets user_version.

DROP INDEX IF EXISTS idx_event_links_to;
DROP TABLE IF EXISTS event_links;
