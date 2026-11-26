-- +goose Up
CREATE TABLE sources (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name TEXT NOT NULL CHECK (length(trim(name)) > 0),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);


CREATE TABLE documents (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    source_id UUID NOT NULL REFERENCES sources(id),
    external_document_id TEXT NOT NULL CHECK (length(trim(external_document_id)) > 0),
    filename TEXT NOT NULL CHECK (length(trim(filename)) > 0),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    CONSTRAINT documents_source_external_id_unique UNIQUE (source_id, external_document_id)
);


CREATE TABLE document_versions (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    document_id UUID NOT NULL REFERENCES documents(id),
    version_number INTEGER NOT NULL CHECK (version_number > 0),
    checksum_sha256 TEXT NOT NULL CHECK (checksum_sha256 ~ '^[0-9a-f]{64}$'),
    size_bytes BIGINT NOT NULL CHECK (size_bytes > 0),
    content_type TEXT NOT NULL,
    object_key TEXT NOT NULL CHECK (length(trim(object_key)) > 0),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    CONSTRAINT document_versions_number_unique UNIQUE (document_id, version_number),
    CONSTRAINT document_versions_checksum_unique UNIQUE (document_id, checksum_sha256)
);

-- +goose Down
DROP TABLE document_versions;
DROP TABLE documents;
DROP TABLE sources;