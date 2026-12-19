package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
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

func NewUploadSessionRepo(db *sql.DB) *UploadSessionRepo {
	return &UploadSessionRepo{
		db:      db,
		writeMu: &sync.Mutex{},
	}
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

		incoming := repository.UploadObservation{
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
		var committed repository.UploadObservation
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
			if !repository.SameUploadObservation(committed, incoming) {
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
			sessionObservation := repository.UploadObservation{
				Generation: exactSession.ObservationGeneration,
				Size:       exactSession.ExpectedSize,
				SHA256:     exactSession.ExpectedSHA256,
				MtimeNS:    exactSession.SourceMTimeNs,
				CtimeNS:    exactSession.SourceCTimeNs,
			}

			if !repository.SameUploadObservation(sessionObservation, incoming) {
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
			} else if repository.BytesEqual(active.ExpectedSHA256, incoming.SHA256) &&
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
	if err := repository.ValidateUploadSessionIdentity(params.AgentID, params.SessionID); err != nil {
		return ingestion.UploadSession{}, err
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
			last_error_code,
			last_error_message,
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
	if err := repository.ValidateAdvanceUploadOffsetParams(params); err != nil {
		return err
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
			staging_key, state, last_error_code, last_error_message,
			expires_at, created_at, updated_at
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
			staging_key, state, last_error_code, last_error_message,
			expires_at, created_at, updated_at
		FROM upload_sessions
		WHERE source_id = ?
		  AND relative_path = ?
		  AND observation_generation = ?
	`, sourceID, relativePath, generation))
}

func scanUploadSession(row interface{ Scan(dest ...any) error }) (ingestion.UploadSession, error) {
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
		&s.LastErrorCode,
		&s.LastErrorMessage,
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

func (r *UploadSessionRepo) GetByID(ctx context.Context, id string) (ingestion.UploadSession, error) {
	row := r.db.QueryRowContext(ctx, `
		SELECT
			id, agent_id, source_id, relative_path,
			observation_generation, expected_size, expected_sha256,
			source_mtime_ns, source_ctime_ns, durable_offset, staging_key,
			state, last_error_code, last_error_message,
			expires_at, created_at, updated_at
		FROM upload_sessions
		WHERE id = ?
	`, id)

	s, err := scanUploadSession(row)
	if errors.Is(err, sql.ErrNoRows) {
		return ingestion.UploadSession{}, ingestion.ErrUploadSessionNotFound
	}
	if err != nil {
		return ingestion.UploadSession{}, fmt.Errorf("get upload session: %w", err)
	}
	return s, nil
}

func (r *UploadSessionRepo) List(ctx context.Context, filter ingestion.ListUploadsFilter) (ingestion.ListUploadsResult, error) {
	limit := repository.ClampLimit(filter.Limit)

	var (
		clauses []string
		args    []any
	)
	if filter.SourceID != "" {
		clauses = append(clauses, "source_id = ?")
		args = append(args, filter.SourceID)
	}
	if filter.AgentID != "" {
		clauses = append(clauses, "agent_id = ?")
		args = append(args, filter.AgentID)
	}
	if filter.Status != nil {
		clauses = append(clauses, "state = ?")
		args = append(args, string(*filter.Status))
	}
	if filter.Cursor != "" {
		t, id, err := repository.DecodeTimeIDCursor(filter.Cursor)
		if err != nil {
			return ingestion.ListUploadsResult{}, err
		}
		ts := formatTime(t)
		clauses = append(clauses, "((created_at < ?) OR (created_at = ? AND id < ?))")
		args = append(args, ts, ts, id)
	}

	where := ""
	if len(clauses) > 0 {
		where = "WHERE " + strings.Join(clauses, " AND ")
	}
	args = append(args, limit+1)

	query := fmt.Sprintf(`
		SELECT
			id, agent_id, source_id, relative_path,
			observation_generation, expected_size, expected_sha256,
			source_mtime_ns, source_ctime_ns, durable_offset, staging_key,
			state, last_error_code, last_error_message,
			expires_at, created_at, updated_at
		FROM upload_sessions
		%s
		ORDER BY created_at DESC, id DESC
		LIMIT ?
	`, where)

	rows, err := r.db.QueryContext(ctx, query, args...)
	if err != nil {
		return ingestion.ListUploadsResult{}, fmt.Errorf("list upload sessions: %w", err)
	}
	defer rows.Close()

	items := make([]ingestion.UploadSession, 0, limit)
	for rows.Next() {
		s, err := scanUploadSession(rows)
		if err != nil {
			return ingestion.ListUploadsResult{}, fmt.Errorf("scan upload session: %w", err)
		}
		items = append(items, s)
	}
	if err := rows.Err(); err != nil {
		return ingestion.ListUploadsResult{}, fmt.Errorf("iterate upload sessions: %w", err)
	}

	var nextCursor string
	if len(items) > limit {
		items = items[:limit]
		last := items[len(items)-1]
		nextCursor = repository.EncodeTimeIDCursor(last.CreatedAt, last.ID)
	}

	return ingestion.ListUploadsResult{
		Items:      items,
		NextCursor: nextCursor,
	}, nil
}
