-- Commits append events only; the full room audit moves to periodic
-- checkpoints. A NULL state marks an audit-only checkpoint migrated from
-- 001: restore replays the journal from genesis up to it and compares the
-- audit, then the server writes a full checkpoint.
CREATE TABLE atlas_checkpoints (
    session_id text NOT NULL REFERENCES atlas_rooms,
    version bigint NOT NULL CHECK (version >= 0),
    state text,
    audit text NOT NULL CHECK (NOT jsonb_path_exists(audit::jsonb, '$.stockpiles.* ? (@ < 0)')),
    PRIMARY KEY (session_id, version)
);
INSERT INTO atlas_checkpoints (session_id, version, state, audit)
SELECT session_id, version, NULL, audit FROM atlas_rooms;
ALTER TABLE atlas_rooms DROP COLUMN audit;
