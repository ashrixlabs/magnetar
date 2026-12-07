package sqlite

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"github.com/ashrixlabs/magnetar/internal/ingestion"
)

// RecordPromotionFailure stores a failed promotion attempt. See the Postgres
// implementation for semantics; both backends must behave identically.
func (r *UploadSessionRepo) RecordPromotionFailure(
	ctx context.Context,
	params ingestion.RecordPromotionFailureParams,
	now time.Time,
) error {
	if err := params.Validate(); err != nil {
		return err
	}

	return withWriteTx(ctx, r.db, r.writeMu, func(tx *sql.Tx) error {
		if params.Permanent {
			const query = `
				UPDATE upload_sessions
				SET state = 'REJECTED',
				    retry_count = retry_count + 1,
				    last_attempt_at = ?,
				    next_retry_at = NULL,
				    last_error_code = ?,
				    last_error_message = ?,
				    updated_at = ?
				WHERE id = ? AND state = 'STAGED'
			`
			ts := formatTime(now)
			if _, err := tx.ExecContext(ctx, query,
				ts, params.ErrorCode, params.ErrorMessage, ts, params.SessionID,
			); err != nil {
				return fmt.Errorf("record permanent promotion failure: %w", err)
			}
			return nil
		}

		const query = `
			UPDATE upload_sessions
			SET retry_count = retry_count + 1,
			    last_attempt_at = ?,
			    next_retry_at = ?,
			    last_error_code = ?,
			    last_error_message = ?,
			    updated_at = ?
			WHERE id = ? AND state = 'STAGED'
		`
		ts := formatTime(now)
		if _, err := tx.ExecContext(ctx, query,
			ts, formatTime(params.NextRetryAt), params.ErrorCode, params.ErrorMessage, ts, params.SessionID,
		); err != nil {
			return fmt.Errorf("record transient promotion failure: %w", err)
		}
		return nil
	})
}
