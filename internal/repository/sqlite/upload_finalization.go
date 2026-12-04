package sqlite

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/ashrixlabs/magnetar/internal/ingestion"
)

func (r *UploadSessionRepo) MarkStaged(ctx context.Context, params ingestion.MarkUploadStagedParams, now time.Time) error {
	return r.markFinalizationState(ctx, params, now, ingestion.UploadStateStaged)
}

func (r *UploadSessionRepo) MarkRejected(ctx context.Context, params ingestion.MarkUploadStagedParams, now time.Time) error {
	return r.markFinalizationState(ctx, params, now, ingestion.UploadStateRejected)
}

func (r *UploadSessionRepo) markFinalizationState(ctx context.Context, params ingestion.MarkUploadStagedParams, now time.Time, target ingestion.UploadState) error {
	if params.AgentID == "" || params.SessionID == "" || len(params.ExpectedSHA256) != 32 {
		return ingestion.ErrInvalidUploadRequest
	}
	err := withWriteTx(ctx, r.db, r.writeMu, func(tx *sql.Tx) error {
		query := `UPDATE upload_sessions SET state = ?, updated_at = ?`
		if target == ingestion.UploadStateRejected {
			query += `, last_error_code = 'INTEGRITY_MISMATCH', last_error_message = 'uploaded content digest does not match expected digest'`
		}
		query += ` WHERE id = ? AND agent_id = ? AND state = 'UPLOADING' AND durable_offset = expected_size AND expected_sha256 = ?`
		args := []any{string(target), formatTime(now), params.SessionID, params.AgentID, params.ExpectedSHA256}
		if target == ingestion.UploadStateStaged {
			query += ` AND expires_at > ?`
			args = append(args, formatTime(now))
		}
		res, err := tx.ExecContext(ctx, query, args...)
		if err != nil {
			return fmt.Errorf("update upload finalization state: %w", err)
		}
		n, err := res.RowsAffected()
		if err != nil {
			return fmt.Errorf("read finalization rows affected: %w", err)
		}
		if n == 1 {
			return nil
		}

		var state string
		var expected, durable int64
		var expiresRaw string
		var digest []byte
		err = tx.QueryRowContext(ctx, `SELECT state, expected_size, durable_offset, expires_at, expected_sha256 FROM upload_sessions WHERE id = ? AND agent_id = ?`, params.SessionID, params.AgentID).Scan(&state, &expected, &durable, &expiresRaw, &digest)
		if errors.Is(err, sql.ErrNoRows) {
			return ingestion.ErrUploadSessionNotFound
		}
		if err != nil {
			return fmt.Errorf("inspect upload after finalization transition miss: %w", err)
		}
		if !bytes.Equal(digest, params.ExpectedSHA256) {
			return ingestion.ErrUploadObservationConflict
		}
		if durable != expected {
			return ingestion.ErrUploadIncomplete
		}
		if state == string(target) {
			return nil
		}
		if state != string(ingestion.UploadStateUploading) {
			return ingestion.ErrUploadSessionNotActive
		}
		expires, err := parseTime(expiresRaw)
		if err != nil {
			return err
		}
		if target == ingestion.UploadStateStaged && !expires.After(now) {
			return ingestion.ErrUploadSessionExpired
		}
		return ingestion.ErrUploadSessionNotActive
	})
	if err != nil {
		return err
	}
	return nil
}
