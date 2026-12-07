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

func (r *ContentObjectRepo) ListAfter(ctx context.Context, afterSHA256 []byte, limit int) ([]ingestion.ContentObject, error) {
	if limit <= 0 {
		return nil, nil
	}

	const query = `
		SELECT content_sha256, size_bytes, object_key, created_at
		FROM content_objects
		WHERE COALESCE(octet_length($1::bytea), 0) = 0
		   OR content_sha256 > $1
		ORDER BY content_sha256 ASC
		LIMIT $2
	`

	rows, err := r.db.Query(ctx, query, afterSHA256, limit)
	if err != nil {
		return nil, fmt.Errorf("list content objects: %w", err)
	}
	defer rows.Close()

	objects := make([]ingestion.ContentObject, 0, limit)

	for rows.Next() {
		var object ingestion.ContentObject

		if err := rows.Scan(
			&object.ContentSha256,
			&object.SizeBytes,
			&object.ObjectKey,
			&object.CreatedAt,
		); err != nil {
			return nil, fmt.Errorf("scan content object: %w", err)
		}

		objects = append(objects, object)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate content objects: %w", err)
	}

	return objects, nil
}
