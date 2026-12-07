package postgres

import (
	"context"
	"fmt"
	"time"

	"github.com/ashrixlabs/magnetar/internal/ingestion"
)

// RecordPromotionFailure stores a failed promotion attempt.
//
// Transient: increments retry_count and schedules next_retry_at.
// Permanent: moves the session STAGED -> REJECTED (cleanup removes its staging file).
//
// If the session is no longer STAGED (for example it was committed by a
// concurrent finalize), nothing changes and nil is returned.
func (r *UploadSessionRepo) RecordPromotionFailure(
	ctx context.Context,
	params ingestion.RecordPromotionFailureParams,
	now time.Time,
) error {
	if err := params.Validate(); err != nil {
		return err
	}

	if params.Permanent {
		const query = `
			UPDATE upload_sessions
			SET state = 'REJECTED',
			    retry_count = retry_count + 1,
			    last_attempt_at = $2,
			    next_retry_at = NULL,
			    last_error_code = $3,
			    last_error_message = $4,
			    updated_at = $2
			WHERE id = $1 AND state = 'STAGED'
		`
		if _, err := r.db.Exec(ctx, query,
			params.SessionID, now, params.ErrorCode, params.ErrorMessage,
		); err != nil {
			return fmt.Errorf("record permanent promotion failure: %w", err)
		}
		return nil
	}

	const query = `
		UPDATE upload_sessions
		SET retry_count = retry_count + 1,
		    last_attempt_at = $2,
		    next_retry_at = $3,
		    last_error_code = $4,
		    last_error_message = $5,
		    updated_at = $2
		WHERE id = $1 AND state = 'STAGED'
	`
	if _, err := r.db.Exec(ctx, query,
		params.SessionID, now, params.NextRetryAt, params.ErrorCode, params.ErrorMessage,
	); err != nil {
		return fmt.Errorf("record transient promotion failure: %w", err)
	}
	return nil
}
