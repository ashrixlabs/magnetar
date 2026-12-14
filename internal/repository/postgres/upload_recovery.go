package postgres

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/ashrixlabs/magnetar/internal/ingestion"
	"github.com/ashrixlabs/magnetar/internal/repository"
)

func (r *UploadSessionRepo) ListActiveUploadForRecovery(ctx context.Context) ([]ingestion.RecoverableUpload, error) {
	const query = `
		SELECT
			id::text,
			agent_id::text,
			state,
			durable_offset,
			expected_size,
			expires_at,
			staging_key
		FROM upload_sessions
		WHERE state IN ('UPLOADING', 'STAGED')
		AND staging_deleted_at IS NULL
		ORDER BY created_at ASC, id ASC
	`

	rows, err := r.db.Query(ctx, query)
	if err != nil {
		return nil, fmt.Errorf("query recoverable uploads: %w", err)
	}
	defer rows.Close()

	var sessions []ingestion.RecoverableUpload

	for rows.Next() {
		var session ingestion.RecoverableUpload
		var state string

		if err := rows.Scan(
			&session.ID,
			&session.AgentID,
			&state,
			&session.DurableOffset,
			&session.ExpectedSize,
			&session.ExpiresAt,
			&session.StagingKey,
		); err != nil {
			return nil, fmt.Errorf("scan recoverable upload: %w", err)
		}

		session.State = ingestion.UploadState(state)
		sessions = append(sessions, session)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate recoverable uploads: %w", err)
	}

	return sessions, nil
}

func (r *UploadSessionRepo) ResetOffsetForRecovery(ctx context.Context, sessionID string, expectedOffset int64, now time.Time) error {
	if err := repository.ValidateRecoveryOffset(expectedOffset); err != nil {
		return err
	}

	const updateQuery = `
		UPDATE upload_sessions
		SET durable_offset = 0,
		    updated_at = $1
		WHERE id = $2
		  AND state = 'UPLOADING'
		  AND durable_offset = $3
		RETURNING id
	`

	var id string
	err := r.db.QueryRow(
		ctx,
		updateQuery,
		now,
		sessionID,
		expectedOffset,
	).Scan(&id)

	if err == nil {
		return nil
	}

	if !errors.Is(err, pgx.ErrNoRows) {
		return fmt.Errorf("reset upload offset: %w", err)
	}

	// The CAS did not match. Determine whether this was a harmless
	// concurrent recovery, a state change, or a genuinely stale offset.
	const lookupQuery = `
		SELECT state, durable_offset
		FROM upload_sessions
		WHERE id = $1
	`

	var state string
	var currentOffset int64

	err = r.db.QueryRow(ctx, lookupQuery, sessionID).Scan(
		&state,
		&currentOffset,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return ingestion.ErrUploadSessionNotFound
	}
	if err != nil {
		return fmt.Errorf("lookup upload after reset conflict: %w", err)
	}

	if ingestion.UploadState(state) != ingestion.UploadStateUploading {
		return ingestion.ErrUploadSessionNotActive
	}

	// Another recovery operation may already have reset it.
	if currentOffset == 0 {
		return nil
	}

	return ingestion.ErrUploadOffsetConflict
}
