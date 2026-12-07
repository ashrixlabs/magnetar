package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"time"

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

	r.writeMu.Lock()
	defer r.writeMu.Unlock()

	const query = `
		UPDATE upload_sessions
		SET state = 'EXPIRED',
		    updated_at = ?
		WHERE id IN (
			SELECT id
			FROM upload_sessions
			WHERE state = 'UPLOADING'
			  AND expires_at <= ?
			ORDER BY expires_at ASC, id ASC
			LIMIT ?
		)
		  AND state = 'UPLOADING'
		  AND expires_at <= ?
	`

	nowValue := formatTime(now.UTC())

	result, err := r.db.ExecContext(
		ctx,
		query,
		nowValue,
		nowValue,
		limit,
		nowValue,
	)
	if err != nil {
		return 0, err
	}

	affected, err := result.RowsAffected()
	if err != nil {
		return 0, err
	}

	return int(affected), nil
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
		SELECT CAST(id AS TEXT), state
		FROM upload_sessions
		WHERE state IN (
			'COMMITTED',
			'EXPIRED',
			'SUPERSEDED',
			'REJECTED'
		)
		  AND staging_deleted_at IS NULL
		  AND updated_at <= ?
		  AND (? = '' OR CAST(id AS TEXT) > ?)
		ORDER BY CAST(id AS TEXT) ASC
		LIMIT ?
	`

	rows, err := r.db.QueryContext(
		ctx,
		query,
		formatTime(olderThan.UTC()),
		afterID,
		afterID,
		limit,
	)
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
	r.writeMu.Lock()
	defer r.writeMu.Unlock()

	const updateQuery = `
		UPDATE upload_sessions
		SET staging_deleted_at = ?
		WHERE id = ?
		  AND state = ?
		  AND staging_deleted_at IS NULL
	`

	result, err := r.db.ExecContext(
		ctx,
		updateQuery,
		formatTime(now.UTC()),
		sessionID,
		expectedState,
	)
	if err != nil {
		return err
	}

	affected, err := result.RowsAffected()
	if err != nil {
		return err
	}

	if affected == 1 {
		return nil
	}

	const inspectQuery = `
		SELECT state, staging_deleted_at
		FROM upload_sessions
		WHERE id = ?
	`

	var currentState ingestion.UploadState
	var deletedAt sql.NullString

	err = r.db.QueryRowContext(
		ctx,
		inspectQuery,
		sessionID,
	).Scan(&currentState, &deletedAt)

	if errors.Is(err, sql.ErrNoRows) {
		return repository.ErrNotFound
	}
	if err != nil {
		return err
	}

	if deletedAt.Valid {
		return nil
	}

	if currentState != expectedState {
		return repository.ErrConflict
	}

	return repository.ErrConflict
}
