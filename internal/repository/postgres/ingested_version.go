package postgres

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/ashrixlabs/magnetar/internal/ingestion"
	"github.com/ashrixlabs/magnetar/internal/repository"
)

type IngestedVersionRepo struct {
	db *pgxpool.Pool
}


func (r *IngestedVersionRepo) Commit(ctx context.Context, params ingestion.CommitVersionParams) error {
	if err := validateCommitPromotionParams(params); err != nil {
		return err
	}

	tx, err := r.db.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return fmt.Errorf("begin promotion commit: %w", err)
	}
	defer func() {
		_ = tx.Rollback(ctx)
	}()

	// Locking the session serializes concurrent attempts to commit
	// the same upload session within PostgreSQL.
	var (
		state          string
		agentID        string
		sourceID       string
		relativePath   string
		generation     int64
		expectedSize   int64
		expectedSHA256 []byte
		sourceMtimeNS  int64
		sourceCtimeNS  int64
	)

	const sessionQuery = `
		SELECT
			state,
			agent_id::text,
			source_id::text,
			relative_path,
			observation_generation,
			expected_size,
			expected_sha256,
			source_mtime_ns,
			source_ctime_ns
		FROM upload_sessions
		WHERE id = $1::uuid
		FOR UPDATE
	`

	err = tx.QueryRow(ctx, sessionQuery, params.SessionID).Scan(
		&state,
		&agentID,
		&sourceID,
		&relativePath,
		&generation,
		&expectedSize,
		&expectedSHA256,
		&sourceMtimeNS,
		&sourceCtimeNS,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return fmt.Errorf(
				"commit promotion: upload session %s not found",
				params.SessionID,
			)
		}
		return fmt.Errorf("read promotion session: %w", err)
	}

	// Do not allow a caller to commit data that does not match
	// the durable upload session.
	if agentID != params.AgentID ||
		sourceID != params.SourceID ||
		relativePath != params.RelativePath ||
		generation != params.ObservationGeneration ||
		expectedSize != params.SizeBytes ||
		sourceMtimeNS != params.SourceMtimeNS ||
		sourceCtimeNS != params.SourceCtimeNS ||
		!equalBytes(expectedSHA256, params.ContentSHA256) {
		return ingestion.ErrPromotionConflict
	}

	// A retry after a successful commit must be harmless.
	if state == "COMMITTED" {
		if err := verifyContentObject(ctx, tx, params); err != nil {
			return err
		}

		if err := verifyCommittedVersion(ctx, tx, params); err != nil {
			return err
		}

		return tx.Commit(ctx)
	}

	if state != "STAGED" {
		return ingestion.ErrSessionNotStaged
	}

	if err := insertOrVerifyContentObject(ctx, tx, params); err != nil {
		return err
	}

	if err := insertOrVerifyIngestedVersion(ctx, tx, params); err != nil {
		return err
	}

	const updateSession = `
		UPDATE upload_sessions
		SET
			state = 'COMMITTED',
			updated_at = $2
		WHERE id = $1::uuid
		  AND state = 'STAGED'
	`

	tag, err := tx.Exec(
		ctx,
		updateSession,
		params.SessionID,
		params.Now,
	)
	if err != nil {
		return fmt.Errorf("mark upload session committed: %w", err)
	}

	if tag.RowsAffected() != 1 {
		return ingestion.ErrSessionNotStaged
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit promotion transaction: %w", err)
	}

	return nil
}

func validateCommitPromotionParams(params ingestion.CommitVersionParams) error {
	if params.SessionID == "" || params.AgentID == "" ||
		params.SourceID == "" || params.RelativePath == "" {
		return fmt.Errorf("commit promotion: missing identity fields")
	}

	if params.ObservationGeneration <= 0 {
		return fmt.Errorf("commit promotion: invalid observation generation")
	}

	if params.SizeBytes < 0 {
		return fmt.Errorf("commit promotion: negative size")
	}

	if len(params.ContentSHA256) != 32 {
		return fmt.Errorf("commit promotion: SHA-256 must be 32 bytes")
	}

	if params.ObjectKey == "" {
		return fmt.Errorf("commit promotion: object key is required")
	}

	if params.Now.IsZero() {
		return fmt.Errorf("commit promotion: timestamp is required")
	}

	return nil
}

func insertOrVerifyContentObject(ctx context.Context,tx pgx.Tx,params ingestion.CommitVersionParams) error {
	const insertQuery = `
		INSERT INTO content_objects (
			content_sha256,
			size_bytes,
			object_key
		)
		VALUES ($1, $2, $3)
		ON CONFLICT (content_sha256) DO NOTHING
	`

	_, err := tx.Exec(
		ctx,
		insertQuery,
		params.ContentSHA256,
		params.SizeBytes,
		params.ObjectKey,
	)
	if err != nil {
		return fmt.Errorf("insert content object: %w", err)
	}

	var (
		sizeBytes int64
		objectKey string
	)

	const selectQuery = `
		SELECT size_bytes, object_key
		FROM content_objects
		WHERE content_sha256 = $1
	`

	err = tx.QueryRow(ctx, selectQuery, params.ContentSHA256).Scan(
		&sizeBytes,
		&objectKey,
	)
	if err != nil {
		return fmt.Errorf("verify content object record: %w", err)
	}

	if sizeBytes != params.SizeBytes || objectKey != params.ObjectKey {
		return ingestion.ErrPromotionConflict
	}

	return nil
}

func insertOrVerifyIngestedVersion(ctx context.Context,tx pgx.Tx,params ingestion.CommitVersionParams) error {
	const insertQuery = `
		INSERT INTO ingested_versions (
			id,
			source_id,
			relative_path,
			observation_generation,
			content_sha256,
			size_bytes,
			source_mtime_ns,
			source_ctime_ns,
			session_id,
			committed_at
		)
		VALUES (
			gen_random_uuid(),
			$1::uuid,
			$2,
			$3,
			$4,
			$5,
			$6,
			$7,
			$8::uuid,
			$9
		)
		ON CONFLICT (
			source_id,
			relative_path,
			observation_generation
		) DO NOTHING
	`

	_, err := tx.Exec(
		ctx,
		insertQuery,
		params.SourceID,
		params.RelativePath,
		params.ObservationGeneration,
		params.ContentSHA256,
		params.SizeBytes,
		params.SourceMtimeNS,
		params.SourceCtimeNS,
		params.SessionID,
		params.Now,
	)
	if err != nil {
		return fmt.Errorf("insert ingested version: %w", err)
	}

	return verifyCommittedVersion(ctx, tx, params)
}

func verifyCommittedVersion(ctx context.Context,tx pgx.Tx,params ingestion.CommitVersionParams) error {
	var (
		sessionID     string
		contentSHA256 []byte
		sizeBytes     int64
		sourceMtimeNS int64
		sourceCtimeNS int64
	)

	const query = `
		SELECT
			session_id::text,
			content_sha256,
			size_bytes,
			source_mtime_ns,
			source_ctime_ns
		FROM ingested_versions
		WHERE source_id = $1::uuid
		  AND relative_path = $2
		  AND observation_generation = $3
	`

	err := tx.QueryRow(
		ctx,
		query,
		params.SourceID,
		params.RelativePath,
		params.ObservationGeneration,
	).Scan(
		&sessionID,
		&contentSHA256,
		&sizeBytes,
		&sourceMtimeNS,
		&sourceCtimeNS,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return ingestion.ErrPromotionConflict
		}
		return fmt.Errorf("verify ingested version: %w", err)
	}

	if sessionID != params.SessionID ||
		!equalBytes(contentSHA256, params.ContentSHA256) ||
		sizeBytes != params.SizeBytes ||
		sourceMtimeNS != params.SourceMtimeNS ||
		sourceCtimeNS != params.SourceCtimeNS {
		return ingestion.ErrPromotionConflict
	}

	return nil
}

func verifyContentObject(ctx context.Context, tx pgx.Tx,params ingestion.CommitVersionParams) error {
	var (
		sizeBytes int64
		objectKey string
	)

	const query = `
		SELECT size_bytes, object_key
		FROM content_objects
		WHERE content_sha256 = $1
	`

	err := tx.QueryRow(ctx, query, params.ContentSHA256).Scan(
		&sizeBytes,
		&objectKey,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return ingestion.ErrPromotionConflict
		}
		return fmt.Errorf("verify committed content object: %w", err)
	}

	if sizeBytes != params.SizeBytes || objectKey != params.ObjectKey {
		return ingestion.ErrPromotionConflict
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

	if errors.Is(err, pgx.ErrNoRows) {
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