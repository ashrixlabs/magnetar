package sqlite

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/ashrixlabs/magnetar/internal/ingestion"
	"github.com/ashrixlabs/magnetar/internal/repository"
	"github.com/google/uuid"
)

type UploadSessionRepo struct {
	db      *sql.DB
	writeMu *sync.Mutex
}

type uploadObservation struct {
	Generation int64
	Size       int64
	SHA256     []byte
	MtimeNS    int64
	CtimeNS    int64
}

func sameObservation(a, b uploadObservation) bool {
	return a.Generation == b.Generation &&
		a.Size == b.Size &&
		a.MtimeNS == b.MtimeNS &&
		a.CtimeNS == b.CtimeNS &&
		bytes.Equal(a.SHA256, b.SHA256)
}

func (r *UploadSessionRepo) InitUpload(ctx context.Context, req ingestion.InitUploadRequest, now time.Time, sessionTTL time.Duration) (ingestion.InitUploadResult, error) {
	var result ingestion.InitUploadResult
	now = now.UTC()
	nowStr := formatTime(now)

	err := withWriteTx(ctx, r.db, r.writeMu, func(tx *sql.Tx) error {
		// 1. Verify source ownership and source configuration.
		var maxFileBytes int64
		var enabled bool

		err := tx.QueryRowContext(ctx, `
			SELECT max_file_bytes, enabled
			FROM sources
			WHERE id = ? AND agent_id = ?
		`, req.SourceID, req.AgentID).Scan(&maxFileBytes, &enabled)

		if errors.Is(err, sql.ErrNoRows) {
			return ingestion.ErrSourceNotFound
		}
		if err != nil {
			return fmt.Errorf("load upload source: %w", err)
		}
		if !enabled {
			return ingestion.ErrSourceDisabled
		}
		if req.ExpectedSize > maxFileBytes {
			return ingestion.ErrSourceFileTooLarge
		}

		// 3. Find the highest accepted generation across versions and sessions.
		var latestGeneration int64
		err = tx.QueryRowContext(ctx, `
			SELECT MAX(
				COALESCE((
					SELECT MAX(observation_generation)
					FROM ingested_versions
					WHERE source_id = ? AND relative_path = ?
				), 0),
				COALESCE((
					SELECT MAX(observation_generation)
					FROM upload_sessions
					WHERE source_id = ? AND relative_path = ?
				), 0)
			)
		`, req.SourceID, req.RelativePath, req.SourceID, req.RelativePath).Scan(&latestGeneration)
		if err != nil {
			return fmt.Errorf("load latest observation generation: %w", err)
		}

		incoming := uploadObservation{
			Generation: req.ObservationGeneration,
			Size:       req.ExpectedSize,
			SHA256:     req.ExpectedSHA256,
			MtimeNS:    req.SourceMtimeNS,
			CtimeNS:    req.SourceCtimeNS,
		}

		if incoming.Generation < latestGeneration {
			return ingestion.ErrStaleUploadObservation
		}

		// 4. Check whether this exact generation already exists.
		var committed uploadObservation
		var committedVersionID string

		err = tx.QueryRowContext(ctx, `
			SELECT
				id,
				observation_generation,
				size_bytes,
				content_sha256,
				source_mtime_ns,
				source_ctime_ns
			FROM ingested_versions
			WHERE source_id = ?
			  AND relative_path = ?
			  AND observation_generation = ?
		`, req.SourceID, req.RelativePath, incoming.Generation).Scan(
			&committedVersionID,
			&committed.Generation,
			&committed.Size,
			&committed.SHA256,
			&committed.MtimeNS,
			&committed.CtimeNS,
		)

		if err == nil {
			if !sameObservation(committed, incoming) {
				return ingestion.ErrUploadObservationConflict
			}

			result.Disposition = ingestion.InitUploadAlreadyCommitted
			result.VersionID = &committedVersionID
			return nil
		}

		if !errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("load committed observation: %w", err)
		}

		exactSession, err := loadSessionByGeneration(
			ctx, tx, req.SourceID, req.RelativePath, incoming.Generation,
		)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("load exact upload session: %w", err)
		}

		if err == nil {
			sessionObservation := uploadObservation{
				Generation: exactSession.ObservationGeneration,
				Size:       exactSession.ExpectedSize,
				SHA256:     exactSession.ExpectedSHA256,
				MtimeNS:    exactSession.SourceMTimeNs,
				CtimeNS:    exactSession.SourceCTimeNs,
			}

			if !sameObservation(sessionObservation, incoming) {
				return ingestion.ErrUploadObservationConflict
			}

			if exactSession.State == ingestion.UploadStateUploading {
				if !exactSession.ExpiresAt.After(now) {
					_, err = tx.ExecContext(ctx, `
						UPDATE upload_sessions
						SET state = 'EXPIRED', updated_at = ?
						WHERE id = ? AND state = 'UPLOADING'
					`, nowStr, exactSession.ID)
					if err != nil {
						return fmt.Errorf("expire upload session: %w", err)
					}

					// Return sentinel error after transaction commits the EXPIRED state.
					result.Disposition = 0
					return nil
				}

				result.Disposition = ingestion.InitUploadResumedSession
				result.Session = &exactSession
				return nil
			}

			return ingestion.ErrUploadObservationConflict
		}

		if incoming.Generation == latestGeneration {
			return ingestion.ErrUploadObservationConflict
		}

		// 5. Check content deduplication.
		var objectKey string
		var objectSize int64

		err = tx.QueryRowContext(ctx, `
			SELECT object_key, size_bytes
			FROM content_objects
			WHERE content_sha256 = ?
		`, incoming.SHA256).Scan(&objectKey, &objectSize)

		if err == nil {
			if objectSize != incoming.Size {
				return ingestion.ErrContentObjectSizeConflict
			}

			if err := retireActiveUpload(ctx, tx, req.SourceID, req.RelativePath, nowStr); err != nil {
				return err
			}

			versionID := uuid.NewString()
			_, err = tx.ExecContext(ctx, `
				INSERT INTO ingested_versions (
					id,
					source_id,
					relative_path,
					observation_generation,
					content_sha256,
					size_bytes,
					source_mtime_ns,
					source_ctime_ns,
					committed_at
				)
				VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
			`,
				versionID,
				req.SourceID,
				req.RelativePath,
				incoming.Generation,
				incoming.SHA256,
				incoming.Size,
				incoming.MtimeNS,
				incoming.CtimeNS,
				nowStr,
			)
			if err != nil {
				return fmt.Errorf("insert deduplicated ingested version: %w", err)
			}

			result.Disposition = ingestion.InitUploadCommittedDeduplicated
			result.VersionID = &versionID
			return nil
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("lookup content object: %w", err)
		}

		// 6. Inspect the single reusable UPLOADING session.
		active, activeErr := loadActiveUpload(ctx, tx, req.SourceID, req.RelativePath)
		if activeErr != nil && !errors.Is(activeErr, sql.ErrNoRows) {
			return fmt.Errorf("load active upload: %w", activeErr)
		}

		if activeErr == nil {
			if !active.ExpiresAt.After(now) {
				_, err = tx.ExecContext(ctx, `
					UPDATE upload_sessions
					SET state = 'EXPIRED', updated_at = ?
					WHERE id = ? AND state = 'UPLOADING'
				`, nowStr, active.ID)
				if err != nil {
					return fmt.Errorf("expire previous upload: %w", err)
				}
			} else if bytes.Equal(active.ExpectedSHA256, incoming.SHA256) &&
				active.ExpectedSize == incoming.Size {
				newExpires := now.Add(sessionTTL)
				_, err = tx.ExecContext(ctx, `
					UPDATE upload_sessions
					SET observation_generation = ?,
					    source_mtime_ns = ?,
					    source_ctime_ns = ?,
					    expires_at = ?,
					    updated_at = ?
					WHERE id = ? AND state = 'UPLOADING'
				`,
					incoming.Generation,
					incoming.MtimeNS,
					incoming.CtimeNS,
					formatTime(newExpires),
					nowStr,
					active.ID,
				)
				if err != nil {
					return fmt.Errorf("advance upload observation: %w", err)
				}

				active.ObservationGeneration = incoming.Generation
				active.SourceMTimeNs = incoming.MtimeNS
				active.SourceCTimeNs = incoming.CtimeNS
				active.ExpiresAt = newExpires
				active.UpdatedAt = now

				result.Disposition = ingestion.InitUploadResumedSession
				result.Session = &active
				return nil
			} else {
				if err := retireActiveUpload(ctx, tx, req.SourceID, req.RelativePath, nowStr); err != nil {
					return err
				}
			}
		}

		// 7. Create a fresh upload session.
		sessionID := uuid.NewString()
		stagingKey := "staging/" + sessionID
		expiresAt := now.Add(sessionTTL)

		session := ingestion.UploadSession{
			ID:                    sessionID,
			AgentID:               req.AgentID,
			SourceID:              req.SourceID,
			RelativePath:          req.RelativePath,
			ObservationGeneration: incoming.Generation,
			ExpectedSize:          req.ExpectedSize,
			ExpectedSHA256:        append([]byte(nil), incoming.SHA256...),
			SourceMTimeNs:         incoming.MtimeNS,
			SourceCTimeNs:         incoming.CtimeNS,
			DurableOffset:         0,
			StagingKey:            stagingKey,
			State:                 ingestion.UploadStateUploading,
			ExpiresAt:             expiresAt,
			CreatedAt:             now,
			UpdatedAt:             now,
		}

		_, err = tx.ExecContext(ctx, `
			INSERT INTO upload_sessions (
				id,
				agent_id,
				source_id,
				relative_path,
				observation_generation,
				expected_size,
				expected_sha256,
				source_mtime_ns,
				source_ctime_ns,
				durable_offset,
				staging_key,
				state,
				expires_at,
				created_at,
				updated_at
			)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 0, ?, 'UPLOADING', ?, ?, ?)
		`,
			session.ID,
			session.AgentID,
			session.SourceID,
			session.RelativePath,
			session.ObservationGeneration,
			session.ExpectedSize,
			session.ExpectedSHA256,
			session.SourceMTimeNs,
			session.SourceCTimeNs,
			session.StagingKey,
			formatTime(session.ExpiresAt),
			nowStr,
			nowStr,
		)
		if err != nil {
			return fmt.Errorf("insert upload session: %w", err)
		}

		result.Disposition = ingestion.InitUploadNewSession
		result.Session = &session
		return nil
	})
	if err != nil {
		return ingestion.InitUploadResult{}, err
	}

	if result.Disposition == 0 {
		return ingestion.InitUploadResult{}, ingestion.ErrUploadSessionExpired
	}

	return result, nil
}

func (r *UploadSessionRepo) GetForUpload(ctx context.Context, params ingestion.GetUploadSessionParams) (ingestion.UploadSession, error) {
	if params.AgentID == "" || params.SessionID == "" {
		return ingestion.UploadSession{}, ingestion.ErrUploadSessionNotFound
	}

	session, err := scanUploadSession(r.db.QueryRowContext(ctx, `
		SELECT
			id,
			agent_id,
			source_id,
			relative_path,
			observation_generation,
			expected_size,
			expected_sha256,
			source_mtime_ns,
			source_ctime_ns,
			durable_offset,
			staging_key,
			state,
			expires_at,
			created_at,
			updated_at
		FROM upload_sessions
		WHERE id = ?
		  AND agent_id = ?
	`, params.SessionID, params.AgentID))

	if errors.Is(err, sql.ErrNoRows) {
		return ingestion.UploadSession{}, ingestion.ErrUploadSessionNotFound
	}
	if err != nil {
		return ingestion.UploadSession{}, fmt.Errorf("get upload session: %w", err)
	}

	return session, nil
}

func (r *UploadSessionRepo) AdvanceOffset(ctx context.Context, params ingestion.AdvanceUploadOffsetParams, now time.Time) error {
	if params.AgentID == "" || params.SessionID == "" {
		return ingestion.ErrUploadSessionNotFound
	}

	if params.ExpectedOffset < 0 || params.NewOffset <= params.ExpectedOffset {
		return ingestion.ErrInvalidUploadOffset
	}

	now = now.UTC()
	nowStr := formatTime(now)

	var affected int64
	err := func() error {
		if r.writeMu != nil {
			r.writeMu.Lock()
			defer r.writeMu.Unlock()
		}

		res, err := r.db.ExecContext(ctx, `
			UPDATE upload_sessions
			SET durable_offset = ?,
			    updated_at = ?
			WHERE id = ?
			  AND agent_id = ?
			  AND state = 'UPLOADING'
			  AND expires_at > ?
			  AND durable_offset = ?
			  AND ? <= expected_size
		`,
			params.NewOffset,
			nowStr,
			params.SessionID,
			params.AgentID,
			nowStr,
			params.ExpectedOffset,
			params.NewOffset,
		)
		if err != nil {
			return fmt.Errorf("advance upload durable offset: %w", err)
		}

		affected, err = res.RowsAffected()
		if err != nil {
			return fmt.Errorf("advance upload durable offset rows affected: %w", err)
		}
		return nil
	}()
	if err != nil {
		return err
	}

	if affected == 1 {
		return nil
	}

	session, err := r.GetForUpload(ctx, ingestion.GetUploadSessionParams{
		AgentID:   params.AgentID,
		SessionID: params.SessionID,
	})
	if err != nil {
		return err
	}

	if session.State != ingestion.UploadStateUploading {
		return ingestion.ErrUploadSessionNotActive
	}

	if !session.ExpiresAt.After(now) {
		if r.writeMu != nil {
			r.writeMu.Lock()
			defer r.writeMu.Unlock()
		}

		_, expireErr := r.db.ExecContext(ctx, `
			UPDATE upload_sessions
			SET state = 'EXPIRED',
			    updated_at = ?
			WHERE id = ?
			  AND agent_id = ?
			  AND state = 'UPLOADING'
			  AND expires_at <= ?
		`, nowStr, params.SessionID, params.AgentID, nowStr)
		if expireErr != nil {
			return fmt.Errorf("expire upload session: %w", expireErr)
		}

		return ingestion.ErrUploadSessionExpired
	}

	if params.NewOffset > session.ExpectedSize {
		return ingestion.ErrInvalidUploadOffset
	}

	if session.DurableOffset != params.ExpectedOffset {
		return ingestion.ErrUploadOffsetConflict
	}

	return ingestion.ErrUploadSessionNotActive
}

func retireActiveUpload(
	ctx context.Context,
	tx *sql.Tx,
	sourceID string,
	relativePath string,
	nowStr string,
) error {
	_, err := tx.ExecContext(ctx, `
		UPDATE upload_sessions
		SET state = CASE
				WHEN expires_at <= ? THEN 'EXPIRED'
				ELSE 'SUPERSEDED'
			END,
			updated_at = ?
		WHERE source_id = ?
		  AND relative_path = ?
		  AND state = 'UPLOADING'
	`, nowStr, nowStr, sourceID, relativePath)
	if err != nil {
		return fmt.Errorf("retire active upload session: %w", err)
	}
	return nil
}

func loadActiveUpload(
	ctx context.Context,
	tx *sql.Tx,
	sourceID string,
	relativePath string,
) (ingestion.UploadSession, error) {
	return scanUploadSession(tx.QueryRowContext(ctx, `
		SELECT
			id, agent_id, source_id, relative_path,
			observation_generation, expected_size, expected_sha256,
			source_mtime_ns, source_ctime_ns, durable_offset,
			staging_key, state, expires_at, created_at, updated_at
		FROM upload_sessions
		WHERE source_id = ?
		  AND relative_path = ?
		  AND state = 'UPLOADING'
	`, sourceID, relativePath))
}

func loadSessionByGeneration(
	ctx context.Context,
	tx *sql.Tx,
	sourceID string,
	relativePath string,
	generation int64,
) (ingestion.UploadSession, error) {
	return scanUploadSession(tx.QueryRowContext(ctx, `
		SELECT
			id, agent_id, source_id, relative_path,
			observation_generation, expected_size, expected_sha256,
			source_mtime_ns, source_ctime_ns, durable_offset,
			staging_key, state, expires_at, created_at, updated_at
		FROM upload_sessions
		WHERE source_id = ?
		  AND relative_path = ?
		  AND observation_generation = ?
	`, sourceID, relativePath, generation))
}

func scanUploadSession(row *sql.Row) (ingestion.UploadSession, error) {
	var s ingestion.UploadSession
	var state string
	var expiresRaw string
	var createdRaw string
	var updatedRaw string

	err := row.Scan(
		&s.ID,
		&s.AgentID,
		&s.SourceID,
		&s.RelativePath,
		&s.ObservationGeneration,
		&s.ExpectedSize,
		&s.ExpectedSHA256,
		&s.SourceMTimeNs,
		&s.SourceCTimeNs,
		&s.DurableOffset,
		&s.StagingKey,
		&state,
		&expiresRaw,
		&createdRaw,
		&updatedRaw,
	)
	if err != nil {
		return s, err
	}

	s.ExpectedSHA256 = append([]byte(nil), s.ExpectedSHA256...)
	s.State = ingestion.UploadState(state)

	s.ExpiresAt, err = parseTime(expiresRaw)
	if err != nil {
		return s, fmt.Errorf("parse upload session expires_at: %w", err)
	}

	s.CreatedAt, err = parseTime(createdRaw)
	if err != nil {
		return s, fmt.Errorf("parse upload session created_at: %w", err)
	}

	s.UpdatedAt, err = parseTime(updatedRaw)
	if err != nil {
		return s, fmt.Errorf("parse upload session updated_at: %w", err)
	}

	return s, nil
}

var _ repository.UploadSessionRepository = (*UploadSessionRepo)(nil)
