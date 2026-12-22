-- +goose Up


-- Cached server-managed source configuration.
CREATE TABLE sources (
    id              TEXT PRIMARY KEY,
    root_path       TEXT NOT NULL,
    scan_interval   INTEGER NOT NULL CHECK (scan_interval > 0),
    max_file_size   INTEGER NOT NULL CHECK (max_file_size > 0),
    enabled         INTEGER NOT NULL DEFAULT 1 CHECK (enabled IN (0, 1)),
    config_revision INTEGER NOT NULL CHECK (config_revision > 0),
    updated_at      INTEGER NOT NULL
);

-- Persistent agent-level metadata.
CREATE TABLE metadata (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
);

-- File observations and upload lifecycle.
CREATE TABLE files (
    source_id       TEXT NOT NULL,
    relative_path   TEXT NOT NULL,

    -- Observation identity.
    generation      INTEGER NOT NULL DEFAULT 1 CHECK (generation > 0),
    size            INTEGER NOT NULL CHECK (size >= 0),
    mtime_ns        INTEGER NOT NULL,
    ctime_ns        INTEGER NOT NULL DEFAULT 0,
    sha256          BLOB CHECK (sha256 IS NULL OR length(sha256) = 32),

    -- Upload lifecycle.
    state           TEXT NOT NULL CHECK (
        state IN (
            'DISCOVERED',
            'INITIALIZING',
            'UPLOADING',
            'FINALIZING',
            'FINALIZE_ACKNOWLEDGED',
            'SERVER_COMMITTED',
            'FAILED'
        )
    ),

    session_id      TEXT NOT NULL DEFAULT '',
    durable_offset  INTEGER NOT NULL DEFAULT 0 CHECK (durable_offset >= 0),

    -- Retry information.
    attempts        INTEGER NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    next_attempt_at INTEGER,
    last_error      TEXT NOT NULL DEFAULT '',

    updated_at      INTEGER NOT NULL,

    PRIMARY KEY (source_id, relative_path),

    FOREIGN KEY (source_id)
        REFERENCES sources(id)
        ON DELETE RESTRICT
);

-- Efficiently find files ready for processing or retry.
CREATE INDEX files_due_idx ON files (state, next_attempt_at);

-- Efficiently find files belonging to a source.
CREATE INDEX files_source_idx ON files (source_id, state);


-- +goose Down

DROP INDEX IF EXISTS files_source_idx;
DROP INDEX IF EXISTS files_due_idx;

DROP TABLE IF EXISTS files;
DROP TABLE IF EXISTS metadata;
DROP TABLE IF EXISTS sources;
