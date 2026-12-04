package postgres

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/ashrixlabs/magnetar/internal/ingestion"
	"github.com/jackc/pgx/v5"
)

func (r *UploadSessionRepo) MarkStaged(ctx context.Context, params ingestion.MarkUploadStagedParams, now time.Time) error {
	if params.AgentID == "" || params.SessionID == "" || len(params.ExpectedSHA256) != 32 {
		return ingestion.ErrInvalidUploadRequest
	}
	const query = `
		UPDATE upload_sessions
		SET state = 'STAGED', updated_at = $1
		WHERE id = $2 AND agent_id = $3
		  AND state = 'UPLOADING'
		  AND durable_offset = expected_size
		  AND expires_at > $1
		  AND expected_sha256 = $4
		RETURNING id
	`
	var id string
	err := r.db.QueryRow(ctx, query, now, params.SessionID, params.AgentID, params.ExpectedSHA256).Scan(&id)
	if err == nil {
		return nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return fmt.Errorf("mark upload staged: %w", err)
	}
	return r.classifyFinalizationMiss(ctx, params, now, ingestion.UploadStateStaged)
}

func (r *UploadSessionRepo) MarkRejected(ctx context.Context, params ingestion.MarkUploadStagedParams, now time.Time) error {
	if params.AgentID == "" || params.SessionID == "" || len(params.ExpectedSHA256) != 32 {
		return ingestion.ErrInvalidUploadRequest
	}
	const query = `
		UPDATE upload_sessions
		SET state = 'REJECTED', updated_at = $1,
		    last_error_code = 'INTEGRITY_MISMATCH',
		    last_error_message = 'uploaded content digest does not match expected digest'
		WHERE id = $2 AND agent_id = $3
		  AND state = 'UPLOADING'
		  AND durable_offset = expected_size
		  AND expected_sha256 = $4
		RETURNING id
	`
	var id string
	err := r.db.QueryRow(ctx, query, now, params.SessionID, params.AgentID, params.ExpectedSHA256).Scan(&id)
	if err == nil {
		return nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return fmt.Errorf("mark upload rejected: %w", err)
	}
	return r.classifyFinalizationMiss(ctx, params, now, ingestion.UploadStateRejected)
}

func (r *UploadSessionRepo) classifyFinalizationMiss(ctx context.Context, params ingestion.MarkUploadStagedParams, now time.Time, target ingestion.UploadState) error {
	var state string
	var expected, durable int64
	var expiresAt time.Time
	var digest []byte
	err := r.db.QueryRow(ctx, `SELECT state, expected_size, durable_offset, expires_at, expected_sha256 FROM upload_sessions WHERE id=$1 AND agent_id=$2`, params.SessionID, params.AgentID).Scan(&state, &expected, &durable, &expiresAt, &digest)
	if errors.Is(err, pgx.ErrNoRows) {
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
	if target == ingestion.UploadStateStaged && !expiresAt.After(now) {
		return ingestion.ErrUploadSessionExpired
	}
	return ingestion.ErrUploadSessionNotActive
}
