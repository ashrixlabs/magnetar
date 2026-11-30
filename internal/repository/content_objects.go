package repository

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)
type ContentObject struct {
	ContentSha256 []byte
	SizeBytes     int64
	ObjectKey     string
	CreatedAt     time.Time
}

type ContentObjectRepository interface {
	GetBySHA256(ctx context.Context, sha256 []byte) (ContentObject, error)
}

type ContentObjectRepo struct {
	db *pgxpool.Pool
}

func (r *ContentObjectRepo) GetBySHA256(ctx context.Context, sha256 []byte) (ContentObject, error) {
	var object ContentObject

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
		return ContentObject{}, ErrNotFound
	}
	if err != nil {
		return ContentObject{}, fmt.Errorf(
			"get content object: %w", err,
		)
	}

	return object, nil
}

var _ ContentObjectRepository = (*ContentObjectRepo)(nil)
