-- +goose Up

CREATE TABLE agents (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    credential_hash BLOB NOT NULL UNIQUE,
    credential_expires_at TEXT,
    status TEXT NOT NULL DEFAULT 'ACTIVE',
    config_revision INTEGER NOT NULL DEFAULT 0 CHECK (config_revision >= 0),
    last_seen_at TEXT,
    created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%f000000Z', 'now')),
    updated_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%f000000Z', 'now')),

    CONSTRAINT agents_status_check CHECK (status IN ('ACTIVE', 'DISABLED'))
);

CREATE INDEX agents_status_idx ON agents (status);
CREATE INDEX agents_last_seen_at_idx ON agents (last_seen_at);

CREATE TABLE agent_configs (
    agent_id TEXT NOT NULL REFERENCES agents(id) ON DELETE CASCADE,
    revision INTEGER NOT NULL DEFAULT 1 CHECK (revision > 0),
    config TEXT NOT NULL CHECK (json_valid(config) AND json_type(config) = 'object'),
    created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%f000000Z', 'now')),
    updated_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%f000000Z', 'now')),

    PRIMARY KEY (agent_id, revision)
);

CREATE TABLE sources (
    id TEXT PRIMARY KEY,
    agent_id TEXT NOT NULL REFERENCES agents(id),
    name TEXT NOT NULL,
    root_path_label TEXT NOT NULL,
    enabled INTEGER NOT NULL DEFAULT 1 CHECK (enabled IN (0, 1)),
    scan_interval_sec INTEGER NOT NULL DEFAULT 300,
    max_file_bytes INTEGER NOT NULL DEFAULT 10737418240,
    created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%f000000Z', 'now')),
    updated_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%f000000Z', 'now')),

    CONSTRAINT sources_id_agent_unique UNIQUE (id, agent_id)
);

CREATE INDEX sources_agent_idx ON sources (agent_id);

CREATE TABLE content_objects (
    content_sha256 BLOB PRIMARY KEY,
    size_bytes INTEGER NOT NULL CHECK (size_bytes >= 0),
    object_key TEXT NOT NULL UNIQUE,
    created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%f000000Z', 'now'))
);

CREATE TABLE upload_sessions (
    id TEXT PRIMARY KEY,
    agent_id TEXT NOT NULL REFERENCES agents(id),
    source_id TEXT NOT NULL,
    relative_path TEXT NOT NULL,
    observation_generation INTEGER NOT NULL DEFAULT 1,
    expected_size INTEGER NOT NULL CHECK (expected_size >= 0),
    expected_sha256 BLOB NOT NULL CHECK (length(expected_sha256) = 32),
    source_mtime_ns INTEGER NOT NULL,
    source_ctime_ns INTEGER NOT NULL,
    durable_offset INTEGER NOT NULL DEFAULT 0 CHECK (durable_offset >= 0 AND durable_offset <= expected_size),
    staging_key TEXT NOT NULL,
    state TEXT NOT NULL DEFAULT 'UPLOADING' CHECK (state IN ('UPLOADING', 'SUPERSEDED', 'STAGED', 'COMMITTED', 'REJECTED', 'EXPIRED')),
    retry_count INTEGER NOT NULL DEFAULT 0,
    next_retry_at TEXT,
    last_attempt_at TEXT,
    last_error_code TEXT NOT NULL DEFAULT '',
    last_error_message TEXT NOT NULL DEFAULT '',
    staging_deleted_at TEXT,
    expires_at TEXT NOT NULL,
    created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%f000000Z', 'now')),
    updated_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%f000000Z', 'now')),

    CONSTRAINT upload_sessions_source_agent_fk
        FOREIGN KEY (source_id, agent_id)
        REFERENCES sources(id, agent_id),

    CONSTRAINT upload_sessions_source_generation_unique UNIQUE (source_id, relative_path, observation_generation)
);

CREATE INDEX idx_upload_sessions_promote
    ON upload_sessions (state, next_retry_at, created_at)
    WHERE state = 'STAGED';

CREATE UNIQUE INDEX upload_sessions_one_uploading
    ON upload_sessions (source_id, relative_path)
    WHERE state = 'UPLOADING';

CREATE INDEX upload_sessions_expiry_idx
    ON upload_sessions (expires_at)
    WHERE state = 'UPLOADING';

CREATE INDEX upload_sessions_cleanup_idx
    ON upload_sessions (id)
    WHERE state IN ('COMMITTED', 'EXPIRED', 'SUPERSEDED', 'REJECTED')
    AND staging_deleted_at IS NULL;

CREATE TABLE ingested_versions (
    id TEXT PRIMARY KEY,
    source_id TEXT NOT NULL REFERENCES sources(id),
    session_id TEXT REFERENCES upload_sessions(id),
    relative_path TEXT NOT NULL,
    observation_generation INTEGER NOT NULL CHECK (observation_generation > 0),
    content_sha256 BLOB NOT NULL REFERENCES content_objects(content_sha256),
    source_mtime_ns INTEGER NOT NULL DEFAULT 0,
    source_ctime_ns INTEGER NOT NULL DEFAULT 0,
    size_bytes INTEGER NOT NULL CHECK (size_bytes >= 0),
    committed_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%f000000Z', 'now')),

    CONSTRAINT ingested_versions_source_path_generation_unique
        UNIQUE (source_id, relative_path, observation_generation)
);

CREATE INDEX ingested_versions_path_history_idx
    ON ingested_versions (
        source_id,
        relative_path,
        observation_generation DESC
    );

-- +goose Down

DROP TABLE IF EXISTS ingested_versions;
DROP TABLE IF EXISTS upload_sessions;
DROP TABLE IF EXISTS content_objects;
DROP TABLE IF EXISTS sources;
DROP TABLE IF EXISTS agent_configs;
DROP TABLE IF EXISTS agents;
