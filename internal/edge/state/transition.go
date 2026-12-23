package state

import (
	"context"
	"errors"
	"fmt"
)

func (s *Store) BeginUpload(ctx context.Context, sourceID, path string, generation int64) error {
	result, err := s.db.ExecContext(ctx, `
		UPDATE files SET
			state = 'INITIALIZING',
			attempts = attempts + 1,
			last_error = '',
			next_attempt_at = NULL,
			updated_at = ?
		WHERE source_id = ?
		  AND relative_path = ?
		  AND generation = ?
		  AND (
				state = 'DISCOVERED'
				OR (
					state = 'FAILED'
					AND (
						next_attempt_at IS NULL
						OR next_attempt_at <= ?
					)
				)
		  )
	`,
		now(), sourceID, path, generation, now(),
	)
	if err != nil {
		return fmt.Errorf("begin upload: %w", err)
	}

	return requireOneRow(result, ErrInvalidState)
}

// StartUpload persists the session returned by the server.
// serverOffset is the server's authoritative durable offset.
func (s *Store) StartUpload(
	ctx context.Context,
	sourceID, path string,
	generation int64,
	sessionID string,
	serverOffset int64,
) error {
	if sessionID == "" {
		return errors.New("session ID is required")
	}

	if serverOffset < 0 {
		return errors.New("server offset cannot be negative")
	}

	result, err := s.db.ExecContext(ctx, `
		UPDATE files SET
			state = 'UPLOADING',
			session_id = ?,
			durable_offset = ?,
			updated_at = ?
		WHERE source_id = ?
		  AND relative_path = ?
		  AND generation = ?
		  AND state = 'INITIALIZING'
		  AND durable_offset <= ?
		  AND size >= ?
	`,
		sessionID,
		serverOffset,
		now(),
		sourceID,
		path,
		generation,
		serverOffset,
		serverOffset,
	)
	if err != nil {
		return fmt.Errorf("start upload: %w", err)
	}

	return requireOneRow(result, ErrInvalidState)
}

// UpdateChunkProgress records a server-acknowledged durable offset.
// Call only after the corresponding server ACK has been received.
func (s *Store) UpdateChunkProgress(
	ctx context.Context,
	sourceID, path string,
	generation int64,
	acknowledgedOffset int64,
) error {
	if acknowledgedOffset < 0 {
		return errors.New("offset cannot be negative")
	}

	result, err := s.db.ExecContext(ctx, `
		UPDATE files SET
			durable_offset = ?,
			updated_at = ?
		WHERE source_id = ?
		  AND relative_path = ?
		  AND generation = ?
		  AND state = 'UPLOADING'
		  AND durable_offset <= ?
		  AND size >= ?
	`,
		acknowledgedOffset,
		now(),
		sourceID,
		path,
		generation,
		acknowledgedOffset,
		acknowledgedOffset,
	)
	if err != nil {
		return fmt.Errorf("update chunk progress: %w", err)
	}

	return requireOneRow(result, ErrInvalidState)
}

func (s *Store) BeginFinalize(
	ctx context.Context,
	sourceID, path string,
	generation int64,
) error {
	result, err := s.db.ExecContext(ctx, `
		UPDATE files SET
			state = 'FINALIZING',
			updated_at = ?
		WHERE source_id = ?
		  AND relative_path = ?
		  AND generation = ?
		  AND state = 'UPLOADING'
		  AND durable_offset = size
	`,
		now(), sourceID, path, generation,
	)
	if err != nil {
		return fmt.Errorf("begin finalize: %w", err)
	}

	return requireOneRow(result, ErrInvalidState)
}

func (s *Store) AcknowledgeFinalize(
	ctx context.Context,
	sourceID, path string,
	generation int64,
) error {
	result, err := s.db.ExecContext(ctx, `
		UPDATE files SET
			state = 'FINALIZE_ACKNOWLEDGED',
			updated_at = ?
		WHERE source_id = ?
		  AND relative_path = ?
		  AND generation = ?
		  AND state = 'FINALIZING'
	`,
		now(), sourceID, path, generation,
	)
	if err != nil {
		return fmt.Errorf("acknowledge finalize: %w", err)
	}

	return requireOneRow(result, ErrInvalidState)
}

func (s *Store) MarkCommitted(
	ctx context.Context,
	sourceID, path string,
	generation int64,
) error {
	result, err := s.db.ExecContext(ctx, `
		UPDATE files SET
			state = 'SERVER_COMMITTED',
			updated_at = ?
		WHERE source_id = ?
		  AND relative_path = ?
		  AND generation = ?
		  AND state = 'FINALIZE_ACKNOWLEDGED'
	`,
		now(), sourceID, path, generation,
	)
	if err != nil {
		return fmt.Errorf("mark committed: %w", err)
	}

	return requireOneRow(result, ErrInvalidState)
}

func (s *Store) MarkFailed(
	ctx context.Context,
	sourceID, path string,
	generation int64,
	message string,
	nextAttemptAt int64,
) error {
	result, err := s.db.ExecContext(ctx, `
		UPDATE files SET
			state = 'FAILED',
			last_error = ?,
			next_attempt_at = ?,
			updated_at = ?
		WHERE source_id = ?
		  AND relative_path = ?
		  AND generation = ?
		  AND state NOT IN (
				'SERVER_COMMITTED',
				'FAILED'
		  )
	`,
		message,
		nextAttemptAt,
		now(),
		sourceID,
		path,
		generation,
	)
	if err != nil {
		return fmt.Errorf("mark failed: %w", err)
	}

	return requireOneRow(result, ErrInvalidState)
}

func requireOneRow(result interface {
	RowsAffected() (int64, error)
}, failure error) error {
	rows, err := result.RowsAffected()
	if err != nil {
		return err
	}

	if rows != 1 {
		return failure
	}

	return nil
}
