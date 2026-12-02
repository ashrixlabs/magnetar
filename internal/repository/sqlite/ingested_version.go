package sqlite

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/ashrixlabs/magnetar/internal/ingestion"
	"github.com/ashrixlabs/magnetar/internal/repository"
)

type IngestedVersionRepo struct {
	db      *sql.DB
	writeMu *sync.Mutex
}

func (r *IngestedVersionRepo) Commit(ctx context.Context, params ingestion.CommitVersionParams) error {
	if len(params.ContentSHA256) != 32 {
		return errors.New("content SHA-256 must be exactly 32 bytes")
	}

	return withWriteTx(ctx, r.db, r.writeMu, func(tx *sql.Tx) error {
		// Handle an exact retry before checking for a newer generation.
		var existingSHA []byte
		var existingSize int64

		err := tx.QueryRowContext(ctx, `
			SELECT content_sha256, size_bytes
			FROM ingested_versions
			WHERE source_id = ?
			  AND relative_path = ?
			  AND observation_generation = ?
		`,
			params.SourceID,
			params.RelativePath,
			params.ObservationGeneration,
		).Scan(&existingSHA, &existingSize)

		if err == nil {
			if bytes.Equal(existingSHA, params.ContentSHA256) &&
				existingSize == params.SizeBytes {
				return nil
			}
			return repository.ErrConflict
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("check existing version: %w", err)
		}

		// Check for latest generation.
		var latestGeneration sql.NullInt64

		err = tx.QueryRowContext(ctx, `
			SELECT MAX(observation_generation)
			FROM ingested_versions
			WHERE source_id = ?
			  AND relative_path = ?
		`, params.SourceID, params.RelativePath).Scan(&latestGeneration)
		if err != nil {
			return fmt.Errorf("read latest observation generation: %w", err)
		}

		if latestGeneration.Valid &&
			params.ObservationGeneration <= latestGeneration.Int64 {
			return repository.ErrConflict
		}

		now := formatTime(time.Now())

		_, err = tx.ExecContext(ctx, `
			INSERT INTO content_objects (
				content_sha256, size_bytes, object_key, created_at
			)
			VALUES (?, ?, ?, ?)
			ON CONFLICT (content_sha256) DO NOTHING
		`,
			params.ContentSHA256,
			params.SizeBytes,
			params.ObjectKey,
			now,
		)
		if err != nil {
			return fmt.Errorf("insert content object: %w", err)
		}

		// A SHA-256 key is immutable. A pre-existing hash must refer to
		// the same size and deterministic object key.
		var storedSize int64
		var storedKey string

		err = tx.QueryRowContext(ctx, `
			SELECT size_bytes, object_key
			FROM content_objects
			WHERE content_sha256 = ?
		`, params.ContentSHA256).Scan(&storedSize, &storedKey)
		if err != nil {
			return fmt.Errorf("verify content object metadata: %w", err)
		}

		if storedSize != params.SizeBytes || storedKey != params.ObjectKey {
			return repository.ErrConflict
		}

		_, err = tx.ExecContext(ctx, `
			INSERT INTO ingested_versions (
				id, source_id, relative_path,
				observation_generation, content_sha256, size_bytes, committed_at
			)
			VALUES (?, ?, ?, ?, ?, ?, ?)
		`,
			params.ID,
			params.SourceID,
			params.RelativePath,
			params.ObservationGeneration,
			params.ContentSHA256,
			params.SizeBytes,
			now,
		)
		if err != nil {
			return fmt.Errorf("insert ingested version: %w", err)
		}

		return nil
	})
}

func (r *IngestedVersionRepo) GetLatest(ctx context.Context, sourceID string, relativePath string) (ingestion.IngestedVersion, error) {
	var version ingestion.IngestedVersion
	var committedRaw string

	err := r.db.QueryRowContext(ctx, `
		SELECT
			id, source_id, relative_path,
			observation_generation, content_sha256,
			size_bytes, committed_at
		FROM ingested_versions
		WHERE source_id = ? AND relative_path = ?
		ORDER BY observation_generation DESC
		LIMIT 1
	`, sourceID, relativePath).Scan(
		&version.ID,
		&version.SourceID,
		&version.RelativePath,
		&version.ObservationGeneration,
		&version.ContentSHA256,
		&version.SizeBytes,
		&committedRaw,
	)

	if errors.Is(err, sql.ErrNoRows) {
		return ingestion.IngestedVersion{}, repository.ErrNotFound
	}
	if err != nil {
		return ingestion.IngestedVersion{}, fmt.Errorf("get latest ingested version: %w", err)
	}

	version.ContentSHA256 = append([]byte(nil), version.ContentSHA256...)
	version.CommittedAt, err = parseTime(committedRaw)
	if err != nil {
		return ingestion.IngestedVersion{}, fmt.Errorf("parse ingested version committed_at: %w", err)
	}

	return version, nil
}

func (r *IngestedVersionRepo) ListByPath(ctx context.Context, sourceID string, relativePath string, limit int) ([]ingestion.IngestedVersion, error) {
	if limit <= 0 {
		return nil, errors.New("version list limit must be positive")
	}

	rows, err := r.db.QueryContext(ctx, `
		SELECT
			id, source_id, relative_path,
			observation_generation, content_sha256,
			size_bytes, committed_at
		FROM ingested_versions
		WHERE source_id = ? AND relative_path = ?
		ORDER BY observation_generation DESC
		LIMIT ?
	`, sourceID, relativePath, limit)
	if err != nil {
		return nil, fmt.Errorf("list ingested versions: %w", err)
	}
	defer rows.Close()

	versions := make([]ingestion.IngestedVersion, 0)

	for rows.Next() {
		var version ingestion.IngestedVersion
		var committedRaw string

		if err := rows.Scan(
			&version.ID,
			&version.SourceID,
			&version.RelativePath,
			&version.ObservationGeneration,
			&version.ContentSHA256,
			&version.SizeBytes,
			&committedRaw,
		); err != nil {
			return nil, fmt.Errorf("scan ingested version: %w", err)
		}

		version.ContentSHA256 = append([]byte(nil), version.ContentSHA256...)
		version.CommittedAt, err = parseTime(committedRaw)
		if err != nil {
			return nil, fmt.Errorf("parse ingested version committed_at: %w", err)
		}

		versions = append(versions, version)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate ingested versions: %w", err)
	}

	return versions, nil
}

var _ repository.IngestedVersionRepository = (*IngestedVersionRepo)(nil)
