package postgres

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"

	// "github.com/ashrixlabs/magnetar/internal/reconciliation"
	"github.com/ashrixlabs/magnetar/internal/background/reconciliation"
	"github.com/ashrixlabs/magnetar/internal/ingestion"
	"github.com/ashrixlabs/magnetar/internal/repository"
)

func (r *UploadSessionRepo) ExpireUploads(
	ctx context.Context,
	now time.Time,
	limit int,
) (int, error) {
	if limit <= 0 {
		return 0, nil
	}

	const query = `
		WITH expired AS (
			SELECT id
			FROM upload_sessions
			WHERE state = 'UPLOADING'
			  AND expires_at <= $1
			ORDER BY expires_at ASC, id ASC
			LIMIT $2
			FOR UPDATE SKIP LOCKED
		)
		UPDATE upload_sessions AS sessions
		SET state = 'EXPIRED',
		    updated_at = $1
		FROM expired
		WHERE sessions.id = expired.id
		  AND sessions.state = 'UPLOADING'
	`

	tag, err := r.db.Exec(ctx, query, now.UTC(), limit)
	if err != nil {
		return 0, err
	}

	return int(tag.RowsAffected()), nil
}

func (r *UploadSessionRepo) ListStagingCleanupCandidates(
	ctx context.Context,
	olderThan time.Time,
	afterID string,
	limit int,
) ([]reconciliation.StagingCleanupCandidate, error) {
	if limit <= 0 {
		return nil, nil
	}

	const query = `
		SELECT id::text, state
		FROM upload_sessions
		WHERE state IN (
			'COMMITTED',
			'EXPIRED',
			'SUPERSEDED',
			'REJECTED'
		)
		  AND staging_deleted_at IS NULL
		  AND updated_at <= $1
		  AND ($2 = '' OR id::text > $2)
		ORDER BY id ASC
		LIMIT $3
	`

	rows, err := r.db.Query(ctx, query, olderThan.UTC(), afterID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	candidates := make([]reconciliation.StagingCleanupCandidate, 0, limit)

	for rows.Next() {
		var candidate reconciliation.StagingCleanupCandidate

		if err := rows.Scan(&candidate.ID, &candidate.State); err != nil {
			return nil, err
		}

		candidates = append(candidates, candidate)
	}

	if err := rows.Err(); err != nil {
		return nil, err
	}

	return candidates, nil
}

func (r *UploadSessionRepo) MarkStagingDeleted(
	ctx context.Context,
	sessionID string,
	expectedState ingestion.UploadState,
	now time.Time,
) error {
	const updateQuery = `
		UPDATE upload_sessions
		SET staging_deleted_at = $3
		WHERE id = $1
		  AND state = $2
		  AND staging_deleted_at IS NULL
		RETURNING id
	`

	var id string
	err := r.db.QueryRow(
		ctx,
		updateQuery,
		sessionID,
		expectedState,
		now.UTC(),
	).Scan(&id)

	if err == nil {
		return nil
	}

	if !errors.Is(err, pgx.ErrNoRows) {
		return err
	}

	const inspectQuery = `
		SELECT state, staging_deleted_at
		FROM upload_sessions
		WHERE id = $1
	`

	var currentState ingestion.UploadState
	var deletedAt *time.Time

	err = r.db.QueryRow(ctx, inspectQuery, sessionID).Scan(
		&currentState,
		&deletedAt,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return repository.ErrNotFound
	}
	if err != nil {
		return err
	}

	// A previous cleanup attempt may already have completed.
	if deletedAt != nil {
		return nil
	}

	if currentState != expectedState {
		return repository.ErrConflict
	}

	return repository.ErrConflict
}
