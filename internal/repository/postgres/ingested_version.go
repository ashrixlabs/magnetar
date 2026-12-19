package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/ashrixlabs/magnetar/internal/ingestion"
	"github.com/ashrixlabs/magnetar/internal/repository"
)

type IngestedVersionRepo struct {
	db *pgxpool.Pool
}

func NewIngestedVersionRepo(db *pgxpool.Pool) *IngestedVersionRepo {
	return &IngestedVersionRepo{db: db}
}

func (r *IngestedVersionRepo) Commit(ctx context.Context, params ingestion.CommitVersionParams) error {
	if err := repository.ValidateCommitPromotionParams(params); err != nil {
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
		!repository.BytesEqual(expectedSHA256, params.ContentSHA256) {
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

func insertOrVerifyContentObject(ctx context.Context, tx pgx.Tx, params ingestion.CommitVersionParams) error {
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

func insertOrVerifyIngestedVersion(ctx context.Context, tx pgx.Tx, params ingestion.CommitVersionParams) error {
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

func verifyCommittedVersion(ctx context.Context, tx pgx.Tx, params ingestion.CommitVersionParams) error {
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
		!repository.BytesEqual(contentSHA256, params.ContentSHA256) ||
		sizeBytes != params.SizeBytes ||
		sourceMtimeNS != params.SourceMtimeNS ||
		sourceCtimeNS != params.SourceCtimeNS {
		return ingestion.ErrPromotionConflict
	}

	return nil
}

func verifyContentObject(ctx context.Context, tx pgx.Tx, params ingestion.CommitVersionParams) error {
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
			iv.id, 
			iv.source_id, 
			s.agent_id,
			iv.relative_path, 
			iv.session_id,
			iv.observation_generation, 
			iv.content_sha256,
			iv.size_bytes, 
			iv.committed_at
		FROM ingested_versions iv
		JOIN sources s ON s.id = iv.source_id
		WHERE iv.source_id = $1 AND iv.relative_path = $2
		ORDER BY iv.observation_generation DESC
		LIMIT 1
	`, sourceID, relativePath).Scan(
		&version.ID,
		&version.SourceID,
		&version.AgentID,
		&version.RelativePath,
		&version.SessionID,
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
	if err := repository.ValidateVersionListLimit(limit); err != nil {
		return nil, err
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

func (r *IngestedVersionRepo) GetByID(ctx context.Context, id string) (ingestion.IngestedVersion, error) {
	var (
		version   ingestion.IngestedVersion
		sessionID sql.NullString
	)

	err := r.db.QueryRow(ctx, `
		SELECT
			v.id::text,
			v.session_id::text,
			v.source_id::text,
			s.agent_id::text,
			v.relative_path,
			v.observation_generation,
			v.content_sha256,
			v.size_bytes,
			v.committed_at
		FROM ingested_versions v
		JOIN sources s ON s.id = v.source_id
		WHERE v.id = $1::uuid
	`, id).Scan(
		&version.ID,
		&sessionID,
		&version.SourceID,
		&version.AgentID,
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
		return ingestion.IngestedVersion{}, fmt.Errorf("get ingested version: %w", err)
	}
	if sessionID.Valid {
		version.SessionID = &sessionID.String
	}
	return version, nil
}

func (r *IngestedVersionRepo) List(ctx context.Context, filter ingestion.ListVersionsFilter) (ingestion.ListVersionsResult, error) {
	limit := repository.ClampLimit(filter.Limit)

	var (
		clauses []string
		args    []any
		argIdx  = 1
	)
	if filter.SourceID != "" {
		clauses = append(clauses, fmt.Sprintf("v.source_id = $%d::uuid", argIdx))
		args = append(args, filter.SourceID)
		argIdx++
	}
	if filter.AgentID != "" {
		clauses = append(clauses, fmt.Sprintf("s.agent_id = $%d::uuid", argIdx))
		args = append(args, filter.AgentID)
		argIdx++
	}
	if filter.Path != "" {
		clauses = append(clauses, fmt.Sprintf("v.relative_path = $%d", argIdx))
		args = append(args, filter.Path)
		argIdx++
	}
	if filter.After != nil {
		clauses = append(clauses, fmt.Sprintf("v.committed_at >= $%d", argIdx))
		args = append(args, filter.After.UTC())
		argIdx++
	}
	if filter.Before != nil {
		clauses = append(clauses, fmt.Sprintf("v.committed_at <= $%d", argIdx))
		args = append(args, filter.Before.UTC())
		argIdx++
	}
	if filter.Cursor != "" {
		t, id, err := repository.DecodeTimeIDCursor(filter.Cursor)
		if err != nil {
			return ingestion.ListVersionsResult{}, err
		}
		clauses = append(clauses, fmt.Sprintf("(v.committed_at, v.id) < ($%d, $%d::uuid)", argIdx, argIdx+1))
		args = append(args, t, id)
		argIdx += 2
	}

	where := ""
	if len(clauses) > 0 {
		where = "WHERE " + strings.Join(clauses, " AND ")
	}
	args = append(args, limit+1)

	query := fmt.Sprintf(`
		SELECT
			v.id::text,
			v.session_id::text,
			v.source_id::text,
			s.agent_id::text,
			v.relative_path,
			v.observation_generation,
			v.content_sha256,
			v.size_bytes,
			v.committed_at
		FROM ingested_versions v
		JOIN sources s ON s.id = v.source_id
		%s
		ORDER BY v.committed_at DESC, v.id DESC
		LIMIT $%d
	`, where, argIdx)

	rows, err := r.db.Query(ctx, query, args...)
	if err != nil {
		return ingestion.ListVersionsResult{}, fmt.Errorf("list ingested versions: %w", err)
	}
	defer rows.Close()

	items := make([]ingestion.IngestedVersion, 0, limit)
	for rows.Next() {
		var (
			v         ingestion.IngestedVersion
			sessionID sql.NullString
		)
		if err := rows.Scan(
			&v.ID,
			&sessionID,
			&v.SourceID,
			&v.AgentID,
			&v.RelativePath,
			&v.ObservationGeneration,
			&v.ContentSHA256,
			&v.SizeBytes,
			&v.CommittedAt,
		); err != nil {
			return ingestion.ListVersionsResult{}, fmt.Errorf("scan ingested version: %w", err)
		}
		if sessionID.Valid {
			v.SessionID = &sessionID.String
		}
		items = append(items, v)
	}
	if err := rows.Err(); err != nil {
		return ingestion.ListVersionsResult{}, fmt.Errorf("iterate ingested versions: %w", err)
	}

	var nextCursor string
	if len(items) > limit {
		items = items[:limit]
		last := items[len(items)-1]
		nextCursor = repository.EncodeTimeIDCursor(last.CommittedAt, last.ID)
	}

	return ingestion.ListVersionsResult{
		Items:      items,
		NextCursor: nextCursor,
	}, nil
}
