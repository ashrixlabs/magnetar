package repository

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5/pgxpool"
)

type UploadSessionRepo struct {
	db *pgxpool.Pool
}

const uploadSessionColumns = `
	id, agent_id, source_id, relative_path,
	observation_generation, expected_size, expected_sha256,
	source_mtime_ns, source_ctime_ns, durable_offset, state, staging_key,
	retry_count, last_error_code, last_error_message, expires_at, created_at, updated_at
`

func scanUploadSession(scanner interface{ Scan(dest ...any) error }) (UploadSession, error) {
	var session UploadSession
	var state string
	var lastErrorCode, lastErrorMessage sql.NullString

	err := scanner.Scan(
		&session.ID,
		&session.AgentID,
		&session.SourceID,
		&session.RelativePath,
		&session.ObservationGeneration,
		&session.ExpectedSize,
		&session.ExpectedSHA256,
		&session.SourceMTimeNs,
		&session.SourceCTimeNs,
		&session.DurableOffset,
		&state,
		&session.StagingKey,
		&session.RetryCount,
		&lastErrorCode,
		&lastErrorMessage,
		&session.ExpiresAt,
		&session.CreatedAt,
		&session.UpdatedAt,
	)
	if err != nil {
		return UploadSession{}, err
	}

	session.State = UploadState(state)
	if lastErrorCode.Valid {
		session.LastErrorCode = &lastErrorCode.String
	}
	if lastErrorMessage.Valid {
		session.LastErrorMessage = &lastErrorMessage.String
	}

	return session, nil
}

func (r *UploadSessionRepo) CreateOrGet(ctx context.Context, params CreateUploadSessionParams) (UploadSession, error) {
	query := `
		INSERT INTO upload_sessions (
			id, agent_id, source_id, relative_path,
			observation_generation, expected_size,
			expected_sha256,source_mtime_ns, source_ctime_ns, 
			staging_key, expires_at
		)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
		ON CONFLICT (
			source_id, relative_path, observation_generation
		) DO NOTHING
		RETURNING ` + uploadSessionColumns

	session, err := scanUploadSession(r.db.QueryRow(
		ctx,
		query,
		params.ID,
		params.AgentID,
		params.SourceID,
		params.RelativePath,
		params.ObservationGeneration,
		params.ExpectedSize,
		params.ExpectedSHA256,
		params.SourceMTimeNs,
		params.SourceCTimeNs,
		params.StagingKey,
		params.ExpiresAt,
	))

	if err == nil {
		return session, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return UploadSession{}, fmt.Errorf("create upload session: %w", err)
	}

	// A session for this observation already exists. Resume it only
	// if the new request describes exactly the same file observation.
	existing, err := r.getByObservation(
		ctx,
		params.SourceID,
		params.RelativePath,
		params.ObservationGeneration,
	)
	if err != nil {
		return UploadSession{}, err
	}

	if existing.AgentID != params.AgentID ||
		existing.ExpectedSize != params.ExpectedSize ||
		existing.StagingKey != params.StagingKey ||
		!equalBytes(existing.ExpectedSHA256, params.ExpectedSHA256) {
		return UploadSession{}, ErrConflict
	}

	return existing, nil
}

func (r *UploadSessionRepo) getByObservation(
	ctx context.Context,
	sourceID string,
	relativePath string,
	generation int64,
) (UploadSession, error) {
	query := `
		SELECT ` + uploadSessionColumns + `
		FROM upload_sessions
		WHERE source_id = $1
		  AND relative_path = $2
		  AND observation_generation = $3
	`

	session, err := scanUploadSession(r.db.QueryRow(
		ctx, query, sourceID, relativePath, generation,
	))
	if errors.Is(err, sql.ErrNoRows) {
		return UploadSession{}, ErrNotFound
	}
	if err != nil {
		return UploadSession{}, fmt.Errorf("get upload session by observation: %w", err)
	}

	return session, nil
}

func (r *UploadSessionRepo) GetByID(ctx context.Context, id string) (UploadSession, error) {
	query := `
		SELECT ` + uploadSessionColumns + `
		FROM upload_sessions
		WHERE id = $1
	`

	session, err := scanUploadSession(r.db.QueryRow(
		ctx, query, id,
	))
	if errors.Is(err, sql.ErrNoRows) {
		return UploadSession{}, ErrNotFound
	}
	if err != nil {
		return UploadSession{}, fmt.Errorf("get upload session: %w", err)
	}

	return session, nil
}

func (r *UploadSessionRepo) AdvanceDurableOffset(ctx context.Context, params AdvanceUploadOffsetParams) error {
	if params.NewOffset <= params.ExpectedOffset {
		return fmt.Errorf("new durable offset must be greater than expected offset")
	}

	result, err := r.db.Exec(ctx, `
		UPDATE upload_sessions
		SET durable_offset = $3, updated_at = NOW()
		WHERE id = $1
		  AND durable_offset = $2
		  AND state = 'UPLOADING'
		  AND $3 <= expected_size
	`,
		params.SessionID,
		params.ExpectedOffset,
		params.NewOffset,
	)
	if err != nil {
		return fmt.Errorf("advance durable upload offset: %w", err)
	}

	rows := result.RowsAffected()

	if rows == 1 {
		return nil
	}

	// Make an exact retry idempotent. This is important when the
	// database committed but the RPC response was lost.
	var currentOffset int64
	var state string

	err = r.db.QueryRow(ctx, `
		SELECT durable_offset, state
		FROM upload_sessions
		WHERE id = $1
	`, params.SessionID).Scan(&currentOffset, &state)

	if errors.Is(err, sql.ErrNoRows) {
		return ErrNotFound
	}
	if err != nil {
		return fmt.Errorf("read current durable offset: %w", err)
	}

	if currentOffset == params.NewOffset && state == "UPLOADING" {
		return nil
	}

	return ErrConflict
}

func (r *UploadSessionRepo) SetState(
	ctx context.Context,
	id string,
	from UploadState,
	to UploadState,
) error {
	result, err := r.db.Exec(ctx, `
		UPDATE upload_sessions
		SET state = $3, updated_at = NOW()
		WHERE id = $1 AND state = $2
	`, id, from, to)
	if err != nil {
		return fmt.Errorf("change upload session state: %w", err)
	}

	rows := result.RowsAffected()

	if rows == 0 {
		return ErrConflict
	}

	return nil
}

func (r *UploadSessionRepo) SetFailure(ctx context.Context, id string, code, reason string) error {
	result, err := r.db.Exec(ctx, `
		UPDATE upload_sessions
		SET state = 'FAILED',
		    last_error_code = $2,
		    last_error_message = $3,
		    retry_count = retry_count + 1,
		    updated_at = NOW()
		WHERE id = $1
		  AND state NOT IN ('COMMITTED', 'EXPIRED')
	`, id, code, reason)
	if err != nil {
		return fmt.Errorf("mark upload session failed: %w", err)
	}

	return affectedOne(result, "mark upload session failed")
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

var _ UploadSessionRepository = (*UploadSessionRepo)(nil)
