package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/ashrixlabs/magnetar/internal/ingestion"
	"github.com/ashrixlabs/magnetar/internal/repository"
	"github.com/jackc/pgx/v5/pgxpool"
)

type ContentObjectRepo struct {
	db *pgxpool.Pool
}


func NewContentObjectRepo(db *pgxpool.Pool) *ContentObjectRepo {
	return &ContentObjectRepo{db: db}
}


func (r *ContentObjectRepo) GetBySHA256(ctx context.Context, sha256 []byte) (ingestion.ContentObject, error) {
	var object ingestion.ContentObject

	err := r.db.QueryRow(ctx, `
		SELECT content_sha256, size_bytes, object_key, created_at
		FROM content_objects
		WHERE content_sha256 = $1
	`, sha256).Scan(
		&object.ContentSha256,
		&object.SizeBytes,
		&object.ObjectKey,
		&object.CreatedAt,
	)

	if errors.Is(err, sql.ErrNoRows) {
		return ingestion.ContentObject{}, repository.ErrNotFound
	}
	if err != nil {
		return ingestion.ContentObject{}, fmt.Errorf(
			"get content object: %w", err,
		)
	}

	return object, nil
}
