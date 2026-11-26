
package document

import (
    "context"
    "errors"
    "fmt"

    "github.com/jackc/pgx/v5"
    "github.com/jackc/pgx/v5/pgconn"
    "github.com/jackc/pgx/v5/pgxpool"
)

type Repository struct {
    pool *pgxpool.Pool
}

func NewRepository(pool *pgxpool.Pool) *Repository {
    return &Repository{pool: pool}
}

func (r *Repository) CreateSource(ctx context.Context, name string) (string, error) {
    var id string

    err := r.pool.QueryRow(
        ctx,
        `INSERT INTO sources (name)
         VALUES ($1)
         RETURNING id::text`,
        name,
    ).Scan(&id)

    if err != nil {
        return "", fmt.Errorf("create source: %w", err)
    }

    return id, nil
}

func (r *Repository) GetDocument(
    ctx context.Context,
    id string,
) (Document, error) {
    var doc Document

    err := r.pool.QueryRow(
        ctx,
        `SELECT
            id::text,
            source_id::text,
            external_document_id,
            filename,
            created_at,
            updated_at
         FROM documents
         WHERE id = $1`,
        id,
    ).Scan(
        &doc.ID,
        &doc.SourceID,
        &doc.ExternalDocumentID,
        &doc.Filename,
        &doc.CreatedAt,
        &doc.UpdatedAt,
    )

    if errors.Is(err, pgx.ErrNoRows) {
        return Document{}, ErrDocumentNotFound
    }

    if err != nil {
        return Document{}, fmt.Errorf("get document: %w", err)
    }

    return doc, nil
}

func (r *Repository) CreateDocument(
    ctx context.Context,
    sourceID string,
    externalID string,
    filename string,
) (Document, error) {
    var doc Document

    err := r.pool.QueryRow(
        ctx,
        `INSERT INTO documents (
            source_id,
            external_document_id,
            filename
         )
         VALUES ($1, $2, $3)
         RETURNING
            id::text,
            source_id::text,
            external_document_id,
            filename,
            created_at,
            updated_at`,
        sourceID,
        externalID,
        filename,
    ).Scan(
        &doc.ID,
        &doc.SourceID,
        &doc.ExternalDocumentID,
        &doc.Filename,
        &doc.CreatedAt,
        &doc.UpdatedAt,
    )

    if err != nil {
        var pgErr *pgconn.PgError

        if errors.As(err, &pgErr) {
            if pgErr.Code == "23505" &&
                pgErr.ConstraintName ==
                    "documents_source_external_id_unique" {
                return Document{}, ErrDocumentExists
            }
        }

        return Document{}, fmt.Errorf("create document: %w", err)
    }

    return doc, nil
}


func (r *Repository) RegisterDocument(
    ctx context.Context,
    sourceID string,
    externalID string,
    filename string,
    checksum string,
    size int64,
    contentType string,
    objectKey string,
) (Document, error) {
    tx, err := r.pool.Begin(ctx)
    if err != nil {
        return Document{}, fmt.Errorf(
            "begin registration transaction: %w",
            err,
        )
    }

    // A transaction must not be left open if an operation fails.
    // Rollback after a successful commit is harmlessly ignored.
    defer func() {
        _ = tx.Rollback(context.Background())
    }()

    var doc Document

    err = tx.QueryRow(
        ctx,
        `INSERT INTO documents (
            source_id,
            external_document_id,
            filename
         )
         VALUES ($1, $2, $3)
         RETURNING
            id::text,
            source_id::text,
            external_document_id,
            filename,
            created_at,
            updated_at`,
        sourceID,
        externalID,
        filename,
    ).Scan(
        &doc.ID,
        &doc.SourceID,
        &doc.ExternalDocumentID,
        &doc.Filename,
        &doc.CreatedAt,
        &doc.UpdatedAt,
    )

    if err != nil {
        return Document{}, fmt.Errorf(
            "insert document: %w",
            err,
        )
    }

    _, err = tx.Exec(
        ctx,
        `INSERT INTO document_versions (
            document_id,
            version_number,
            checksum_sha256,
            size_bytes,
            content_type,
            object_key
         )
         VALUES ($1, 1, $2, $3, $4, $5)`,
        doc.ID,
        checksum,
        size,
        contentType,
        objectKey,
    )

    if err != nil {
        return Document{}, fmt.Errorf(
            "insert first document version: %w",
            err,
        )
    }

    if err := tx.Commit(ctx); err != nil {
        return Document{}, fmt.Errorf(
            "commit document registration: %w",
            err,
        )
    }

    return doc, nil
}




