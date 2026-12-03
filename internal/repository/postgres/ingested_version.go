package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/ashrixlabs/magnetar/internal/ingestion"
	"github.com/ashrixlabs/magnetar/internal/repository"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type IngestedVersionRepo struct {
	db *pgxpool.Pool
}

func (r *IngestedVersionRepo) Commit(ctx context.Context, params ingestion.CommitVersionParams) error {
	if len(params.ContentSHA256) != 32 {
		return errors.New("content SHA-256 must be exactly 32 bytes")
	}

	tx, err := r.db.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return fmt.Errorf("begin version commit: %w", err)
	}
	defer tx.Rollback(ctx)

	// Serialize commits for this source/path. This also protects the
	// first commit, where no existing version row is available to lock.
	lockKey := params.SourceID + ":" + params.RelativePath

	// var lockAcquired any

	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`, lockKey); err != nil {
		return fmt.Errorf("lock source path for commit: %w", err)
	}

	// Handle an exact retry before checking for a newer generation.
	var existingSHA []byte
	var existingSize int64

	err = tx.QueryRow(ctx, `
		SELECT content_sha256, size_bytes
		FROM ingested_versions
		WHERE source_id = $1
		  AND relative_path = $2
		  AND observation_generation = $3
	`,
		params.SourceID,
		params.RelativePath,
		params.ObservationGeneration,
	).Scan(&existingSHA, &existingSize)

	if err == nil {
		if equalBytes(existingSHA, params.ContentSHA256) &&
			existingSize == params.SizeBytes {
			return tx.Commit(ctx)
		}
		return repository.ErrConflict
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("check existing version: %w", err)
	}

	// Check for latest generation
	var latestGeneration sql.NullInt64

	err = tx.QueryRow(ctx, `
		SELECT MAX(observation_generation)
		FROM ingested_versions
		WHERE source_id = $1
		  AND relative_path = $2
	`, params.SourceID, params.RelativePath).Scan(&latestGeneration)
	if err != nil {
		return fmt.Errorf("read latest observation generation: %w", err)
	}

	if latestGeneration.Valid &&
		params.ObservationGeneration <= latestGeneration.Int64 {
		return repository.ErrConflict
	}

	//Add the content of the new generation
	_, err = tx.Exec(ctx, `
		INSERT INTO content_objects (
			content_sha256, size_bytes, object_key
		)
		VALUES ($1, $2, $3)
		ON CONFLICT (content_sha256) DO NOTHING
	`,
		params.ContentSHA256,
		params.SizeBytes,
		params.ObjectKey,
	)
	if err != nil {
		return fmt.Errorf("insert content object: %w", err)
	}

	// A SHA-256 key is immutable. A pre-existing hash must refer to
	// the same size and deterministic object key.
	var storedSize int64
	var storedKey string

	err = tx.QueryRow(ctx, `
		SELECT size_bytes, object_key
		FROM content_objects
		WHERE content_sha256 = $1
	`, params.ContentSHA256).Scan(&storedSize, &storedKey)
	if err != nil {
		return fmt.Errorf("verify content object metadata: %w", err)
	}

	if storedSize != params.SizeBytes || storedKey != params.ObjectKey {
		return repository.ErrConflict
	}

	_, err = tx.Exec(ctx, `
		INSERT INTO ingested_versions (
			id, source_id, relative_path,
			observation_generation, content_sha256, size_bytes
		)
		VALUES ($1, $2, $3, $4, $5, $6)
	`,
		params.ID,
		params.SourceID,
		params.RelativePath,
		params.ObservationGeneration,
		params.ContentSHA256,
		params.SizeBytes,
	)
	if err != nil {
		return fmt.Errorf("insert ingested version: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit ingested version transaction: %w", err)
	}

	return nil
}

func (r *IngestedVersionRepo) GetLatest(ctx context.Context, sourceID string, relativePath string) (ingestion.IngestedVersion, error) {
	var version ingestion.IngestedVersion

	err := r.db.QueryRow(ctx, `
		SELECT
			id, source_id, relative_path,
			observation_generation, content_sha256,
			size_bytes, committed_at
		FROM ingested_versions
		WHERE source_id = $1 AND relative_path = $2
		ORDER BY observation_generation DESC
		LIMIT 1
	`, sourceID, relativePath).Scan(
		&version.ID,
		&version.SourceID,
		&version.RelativePath,
		&version.ObservationGeneration,
		&version.ContentSHA256,
		&version.SizeBytes,
		&version.CommittedAt,
	)

	if errors.Is(err, sql.ErrNoRows) {
		return ingestion.IngestedVersion{}, repository.ErrNotFound
	}
	if err != nil {
		return ingestion.IngestedVersion{}, fmt.Errorf(
			"get latest ingested version: %w", err,
		)
	}

	return version, nil
}

func (r *IngestedVersionRepo) ListByPath(ctx context.Context, sourceID string, relativePath string, limit int) ([]ingestion.IngestedVersion, error) {
	if limit <= 0 {
		return nil, errors.New("version list limit must be positive")
	}

	rows, err := r.db.Query(ctx, `
		SELECT
			id, source_id, relative_path,
			observation_generation, content_sha256,
			size_bytes, committed_at
		FROM ingested_versions
		WHERE source_id = $1 AND relative_path = $2
		ORDER BY observation_generation DESC
		LIMIT $3
	`, sourceID, relativePath, limit)
	if err != nil {
		return nil, fmt.Errorf("list ingested versions: %w", err)
	}
	defer rows.Close()

	versions := make([]ingestion.IngestedVersion, 0)

	for rows.Next() {
		var version ingestion.IngestedVersion

		if err := rows.Scan(
			&version.ID,
			&version.SourceID,
			&version.RelativePath,
			&version.ObservationGeneration,
			&version.ContentSHA256,
			&version.SizeBytes,
			&version.CommittedAt,
		); err != nil {
			return nil, fmt.Errorf("scan ingested version: %w", err)
		}

		versions = append(versions, version)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate ingested versions: %w", err)
	}

	return versions, nil
}

func equalBytes(a, b []byte) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

var _ repository.IngestedVersionRepository = (*IngestedVersionRepo)(nil)
