CREATE TABLE IF NOT EXISTS atlas_rooms (
    session_id text PRIMARY KEY,
    config text NOT NULL,
    version bigint NOT NULL CHECK (version >= 0),
    audit text NOT NULL CHECK (NOT jsonb_path_exists(audit::jsonb, '$.stockpiles.* ? (@ < 0)')),
    access_state text NOT NULL
);
CREATE TABLE IF NOT EXISTS atlas_events (
    session_id text REFERENCES atlas_rooms,
    version bigint NOT NULL,
    batch text NOT NULL,
    PRIMARY KEY (session_id, version)
);
CREATE TABLE IF NOT EXISTS atlas_runs (
    id boolean PRIMARY KEY CHECK (id),
    starts bigint NOT NULL
);
