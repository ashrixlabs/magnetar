-- +goose Up

CREATE TABLE agents (
    id UUID PRIMARY KEY,
    name TEXT NOT NULL,
    credential_hash BYTEA NOT NULL UNIQUE,
    credential_expires_at TIMESTAMPTZ,
    status TEXT NOT NULL DEFAULT 'ACTIVE',
    config_revision BIGINT NOT NULL DEFAULT 0 CHECK (config_revision >= 0),
    last_seen_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    CONSTRAINT agents_status_check CHECK (status IN ('ACTIVE', 'DISABLED'))
);

CREATE INDEX agents_status_idx ON agents (status);
CREATE INDEX agents_last_seen_at_idx ON agents(last_seen_at);

CREATE TABLE agent_configs (
    agent_id UUID NOT NULL REFERENCES agents(id) ON DELETE CASCADE,
    revision BIGINT NOT NULL DEFAULT 1 CHECK (revision > 0),
    config JSONB NOT NULL CHECK (jsonb_typeof(config) = 'object'),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    PRIMARY KEY (agent_id, revision)
);

CREATE TABLE sources (
    id UUID PRIMARY KEY,
    agent_id UUID NOT NULL REFERENCES agents(id),
    name TEXT NOT NULL,
    root_path_label TEXT NOT NULL,
    enabled BOOLEAN NOT NULL DEFAULT TRUE,
    scan_interval_sec  INTEGER NOT NULL DEFAULT 300,
    max_file_bytes     BIGINT NOT NULL DEFAULT 10737418240,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    CONSTRAINT sources_id_agent_unique UNIQUE (id, agent_id)
);

CREATE INDEX sources_agent_idx ON sources (agent_id);


CREATE TABLE content_objects (
    content_sha256 BYTEA PRIMARY KEY,
    size_bytes BIGINT NOT NULL CHECK (size_bytes >= 0),
    object_key TEXT NOT NULL UNIQUE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    CONSTRAINT content_objects_size_nonnegative CHECK (size_bytes >= 0)
);

CREATE TABLE upload_sessions (
    id UUID PRIMARY KEY,
    agent_id UUID NOT NULL REFERENCES agents(id),
    source_id UUID NOT NULL,    
    relative_path TEXT NOT NULL,
    observation_generation BIGINT NOT NULL DEFAULT 1,
    expected_size BIGINT NOT NULL CHECK (expected_size >= 0),
    expected_sha256 BYTEA NOT NULL,
    source_mtime_ns        BIGINT NOT NULL,
    source_ctime_ns        BIGINT NOT NULL,
    durable_offset BIGINT NOT NULL DEFAULT 0 CHECK (durable_offset >= 0),
    staging_key TEXT NOT NULL,
    state TEXT NOT NULL DEFAULT 'UPLOADING' CHECK (state IN ('UPLOADING', 'SUPERSEDED', 'STAGED', 'COMMITTED', 'REJECTED', 'EXPIRED')),
    retry_count            INTEGER NOT NULL DEFAULT 0,
    next_retry_at          TIMESTAMPTZ,
    last_attempt_at        TIMESTAMPTZ,
    last_error_code        TEXT NOT NULL DEFAULT '',
    last_error_message     TEXT NOT NULL DEFAULT '',
    staging_deleted_at TIMESTAMPTZ,
    expires_at TIMESTAMPTZ NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

   
    CONSTRAINT upload_sessions_source_agent_fk
        FOREIGN KEY (source_id, agent_id)
        REFERENCES sources(id, agent_id),

    CONSTRAINT upload_sessions_sha256_length CHECK (octet_length(expected_sha256) = 32),
    CONSTRAINT upload_sessions_offset_valid CHECK ( durable_offset >= 0 AND durable_offset <= expected_size),
    CONSTRAINT upload_sessions_source_generation_unique UNIQUE (source_id, relative_path, observation_generation)
);

CREATE INDEX idx_upload_sessions_promote ON upload_sessions(state, next_retry_at, created_at) WHERE state = 'STAGED';

CREATE UNIQUE INDEX upload_sessions_one_uploading
    ON upload_sessions (source_id, relative_path)
    WHERE state = 'UPLOADING';

CREATE INDEX upload_sessions_expiry_idx
    ON upload_sessions (expires_at)
    WHERE state = 'UPLOADING';

CREATE INDEX upload_sessions_cleanup_idx
    ON upload_sessions (updated_at)
    WHERE state IN ('EXPIRED', 'SUPERSEDED', 'REJECTED')
      AND staging_deleted_at IS NULL;




CREATE TABLE ingested_versions (
    id UUID PRIMARY KEY,
    source_id UUID NOT NULL REFERENCES sources(id),
    session_id UUID REFERENCES upload_sessions(id),
    relative_path TEXT NOT NULL,
    observation_generation BIGINT NOT NULL CHECK (observation_generation > 0),
    content_sha256 BYTEA NOT NULL REFERENCES content_objects(content_sha256),
    source_mtime_ns BIGINT NOT NULL,
    source_ctime_ns BIGINT NOT NULL,
    size_bytes BIGINT NOT NULL CHECK (size_bytes >= 0),
    committed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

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
