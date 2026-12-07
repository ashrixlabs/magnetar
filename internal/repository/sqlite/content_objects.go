package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/ashrixlabs/magnetar/internal/ingestion"
	"github.com/ashrixlabs/magnetar/internal/repository"
)

type ContentObjectRepo struct {
	db *sql.DB
}

func NewContentObjectRepo(db *sql.DB) *ContentObjectRepo {
	return &ContentObjectRepo{db: db}
}

func (r *ContentObjectRepo) GetBySHA256(ctx context.Context, sha256 []byte) (ingestion.ContentObject, error) {
	var object ingestion.ContentObject
	var createdRaw string

	err := r.db.QueryRowContext(ctx, `
		SELECT content_sha256, size_bytes, object_key, created_at
		FROM content_objects
		WHERE content_sha256 = ?
	`, sha256).Scan(
		&object.ContentSha256,
		&object.SizeBytes,
		&object.ObjectKey,
		&createdRaw,
	)

	if errors.Is(err, sql.ErrNoRows) {
		return ingestion.ContentObject{}, repository.ErrNotFound
	}
	if err != nil {
		return ingestion.ContentObject{}, fmt.Errorf("get content object: %w", err)
	}

	object.ContentSha256 = append([]byte(nil), object.ContentSha256...)
	object.CreatedAt, err = parseTime(createdRaw)
	if err != nil {
		return ingestion.ContentObject{}, fmt.Errorf("parse content object created_at: %w", err)
	}

	return object, nil
}
