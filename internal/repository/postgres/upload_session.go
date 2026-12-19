package postgres

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"
	"uuid"

	"github.com/ashrixlabs/magnetar/internal/ingestion"
	"github.com/ashrixlabs/magnetar/internal/repository"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type UploadSessionRepo struct {
	db *pgxpool.Pool
}

func NewUploadSessionRepo(db *pgxpool.Pool) *UploadSessionRepo {
	return &UploadSessionRepo{db: db}
}

func (r *UploadSessionRepo) InitUpload(ctx context.Context, req ingestion.InitUploadRequest, now time.Time, sessionTTL time.Duration) (ingestion.InitUploadResult, error) {
	var result ingestion.InitUploadResult

	tx, err := r.db.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return result, fmt.Errorf("begin upload initialization: %w", err)
	}
	defer func() {
		_ = tx.Rollback(ctx)
	}()

	// ------------------------------------------------------------
	// 1. Verify source ownership and source configuration.
	//
	// The authenticated agent ID is supplied by the application
	// service, not trusted from the protobuf request.
	//
	// FOR SHARE prevents a concurrent source disable/update from
	// racing with this initialization transaction.
	// ------------------------------------------------------------

	// Confirm ownership and obtain the source-specific file-size limit.
	// FOR SHARE prevents a concurrent source disable/update from racing
	// with this initialization transaction.
	var maxFileBytes int64
	var enabled bool

	err = tx.QueryRow(ctx, `
		SELECT max_file_bytes, enabled
		FROM sources
		WHERE id = $1 AND agent_id = $2
		FOR SHARE
	`, req.SourceID, req.AgentID).Scan(&maxFileBytes, &enabled)

	if errors.Is(err, pgx.ErrNoRows) {
		return result, ingestion.ErrSourceNotFound
	}
	if err != nil {
		return result, fmt.Errorf("load upload source: %w", err)
	}
	if !enabled {
		return result, ingestion.ErrSourceDisabled
	}
	if req.ExpectedSize > maxFileBytes {
		return result, ingestion.ErrSourceFileTooLarge
	}

	// ------------------------------------------------------------
	// 2. Serialize all initialization decisions for this logical
	// file across server instances.
	//
	// File identity is exactly (source_id, relative_path).
	// Do not use inode numbers or content hashes as file identity.
	//
	// The advisory transaction lock remains held until commit or
	// rollback.
	// ------------------------------------------------------------

	// Serialize all decisions for this logical file.
	lockKey := req.SourceID + ":" + req.RelativePath
	_, err = tx.Exec(ctx, `
		SELECT pg_advisory_xact_lock(hashtextextended($1, 0))
	`, lockKey)
	if err != nil {
		return result, fmt.Errorf("lock upload path: %w", err)
	}

	// ------------------------------------------------------------
	// 3. Find the highest accepted generation.
	//
	// We use BOTH versions and sessions:
	// - versions preserve accepted committed observations,
	// - sessions preserve observations whose transfer has not
	//   reached the version ledger yet.
	//
	// Dead sessions remain in history, so cleanup must not remove
	// them before the configured retention period.
	// ------------------------------------------------------------

	// The generation watermark includes both committed versions and
	// retained upload-session history.
	var latestGeneration int64
	err = tx.QueryRow(ctx, `
		SELECT GREATEST(
			COALESCE((
				SELECT MAX(observation_generation)
				FROM ingested_versions
				WHERE source_id = $1 AND relative_path = $2
			), 0),
			COALESCE((
				SELECT MAX(observation_generation)
				FROM upload_sessions
				WHERE source_id = $1 AND relative_path = $2
			), 0)
		)
	`, req.SourceID, req.RelativePath).Scan(&latestGeneration)
	if err != nil {
		return result, fmt.Errorf("load latest observation generation: %w", err)
	}

	incoming := repository.UploadObservation{
		Generation: req.ObservationGeneration,
		Size:       req.ExpectedSize,
		SHA256:     req.ExpectedSHA256,
		MtimeNS:    req.SourceMtimeNS,
		CtimeNS:    req.SourceCtimeNS,
	}

	if incoming.Generation < latestGeneration {
		return result, ingestion.ErrStaleUploadObservation
	}

	// ------------------------------------------------------------
	// 4. Check whether this exact generation already exists.
	//
	// A generation cannot identify two different observations.
	// A retry with changed metadata is a conflict, not a new
	// upload. The agent must re-observe and advance its generation.
	// ------------------------------------------------------------

	// Check the ingestion version table if the file with its relative path and
	// generation already exist
	var committed repository.UploadObservation
	var committedVersionID string

	err = tx.QueryRow(ctx, `
		SELECT
			id,
			observation_generation,
			size_bytes,
			content_sha256,
			source_mtime_ns,
			source_ctime_ns
		FROM ingested_versions
		WHERE source_id = $1
		  AND relative_path = $2
		  AND observation_generation = $3
	`, req.SourceID, req.RelativePath, incoming.Generation).Scan(
		&committedVersionID,
		&committed.Generation,
		&committed.Size,
		&committed.SHA256,
		&committed.MtimeNS,
		&committed.CtimeNS,
	)

	if err == nil {
		// Since the generation was found in the ingested version, we must
		// check if all the file characteristics are the same, if any change
		// we throw conflit error, because at least must be higher generation
		if !repository.SameUploadObservation(committed, incoming) {
			return result, ingestion.ErrUploadObservationConflict
		}

		result.Disposition = ingestion.InitUploadAlreadyCommitted
		result.VersionID = &committedVersionID

		if err := tx.Commit(ctx); err != nil {
			return ingestion.InitUploadResult{}, fmt.Errorf("commit upload initialization: %w", err)
		}
		return result, nil
	}

	if !errors.Is(err, pgx.ErrNoRows) {
		return result, fmt.Errorf("load committed observation: %w", err)
	}

	// Now we also check the session
	// Then check for a session created for this exact generation.
	exactSession, err := loadSessionByGeneration(
		ctx, tx, req.SourceID, req.RelativePath, incoming.Generation,
	)

	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return result, fmt.Errorf("load exact upload session: %w", err)
	}

	if err == nil {

		sessionObservation := repository.UploadObservation{
			Generation: exactSession.ObservationGeneration,
			Size:       exactSession.ExpectedSize,
			SHA256:     exactSession.ExpectedSHA256,
			MtimeNS:    exactSession.SourceMTimeNs,
			CtimeNS:    exactSession.SourceCTimeNs,
		}

		// Since the generation was found in the upload session, we must
		// check if all the file characteristics are the same, if any change
		// we throw conflit error.
		if !repository.SameUploadObservation(sessionObservation, incoming) {
			return result, ingestion.ErrUploadObservationConflict
		}

		// Now if there is a change, we must also verify the upload session must
		// have a state of uploading, and also must not have an expired date.
		if exactSession.State == ingestion.UploadStateUploading {

			// If expired, we update the session as expired, this will let
			// the agent or connector to retry to reopen a new session
			if !exactSession.ExpiresAt.After(now) {
				_, err = tx.Exec(ctx, `
					UPDATE upload_sessions
					SET state = 'EXPIRED', updated_at = $2
					WHERE id = $1 AND state = 'UPLOADING'
				`, exactSession.ID, now)
				if err != nil {
					return result, fmt.Errorf("expire upload session: %w", err)
				}

				// Note: if an exact-generation session has expired, this implementation returns ErrUploadSessionExpired.
				// The agent must report a new observation generation before creating another session.
				// That preserves the rule that a generation cannot be silently reused.

				if err := tx.Commit(ctx); err != nil {
					return result, fmt.Errorf("commit expired session: %w", err)
				}

				return result, ingestion.ErrUploadSessionExpired
			}

			// Now we are sure that there is still an active session going on
			// So we send the session which has the offset inside
			result.Disposition = ingestion.InitUploadResumedSession
			result.Session = &exactSession

			if err := tx.Commit(ctx); err != nil {
				return ingestion.InitUploadResult{}, fmt.Errorf("commit upload initialization: %w", err)
			}
			return result, nil
		}

		// STAGED and terminal sessions are deliberately not reopened.
		return result, ingestion.ErrUploadObservationConflict
	}

	// A generation equal to the watermark must have an exact committed
	// version or exact session. Otherwise it has already been consumed.
	if incoming.Generation == latestGeneration {
		return result, ingestion.ErrUploadObservationConflict
	}

	// ------------------------------------------------------------
	// 5. Check content deduplication.
	//
	// Every accepted observation gets a version record, even when
	// its bytes already exist.
	//
	// If the content object exists, we do not create an upload
	// session. We create a new version referencing the existing
	// object. This preserves generation history without duplicate
	// storage or network transfer.
	// ------------------------------------------------------------

	// A previously committed content object means no transfer is needed(dedup).
	// We still create a new ledger version for this new observation.
	var objectKey string
	var objectSize int64

	err = tx.QueryRow(ctx, `
		SELECT object_key, size_bytes
		FROM content_objects
		WHERE content_sha256 = $1
	`, incoming.SHA256).Scan(&objectKey, &objectSize)

	if err == nil {
		if objectSize != incoming.Size {
			return result, ingestion.ErrContentObjectSizeConflict
		}

		// We update the uploading session to superseded if the
		// uploading session exists.
		_, err := tx.Exec(ctx, `
		UPDATE upload_sessions
		SET state = CASE
				WHEN expires_at <= $3 THEN 'EXPIRED'
				ELSE 'SUPERSEDED'
			END,
			updated_at = $3
		WHERE source_id = $1
		  AND relative_path = $2
		  AND state = 'UPLOADING'
	`, req.SourceID, req.RelativePath, now)

		if err != nil {
			return result, fmt.Errorf("retire active upload session: %w", err)
		}

		// Insert the new version referencing the same object in storage
		versionID := uuid.New()
		_, err = tx.Exec(ctx, `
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
			VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)
		`,
			versionID,
			req.SourceID,
			req.RelativePath,
			incoming.Generation,
			incoming.SHA256,
			incoming.Size,
			incoming.MtimeNS,
			incoming.CtimeNS,
			now,
		)
		if err != nil {
			return result, fmt.Errorf("insert deduplicated ingested version: %w", err)
		}

		result.Disposition = ingestion.InitUploadCommittedDeduplicated
		versionIDToString := versionID.String()
		result.VersionID = &versionIDToString

		if err := tx.Commit(ctx); err != nil {
			return ingestion.InitUploadResult{}, fmt.Errorf("commit upload initialization: %w", err)
		}
		return result, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return result, fmt.Errorf("lookup content object: %w", err)
	}

	// ------------------------------------------------------------
	// 6. Inspect the single reusable UPLOADING session.
	//
	// If its content is identical, it can be reused for the newer
	// observation. If its content differs, the old session becomes
	// SUPERSEDED and a new session is created.
	//
	// STAGED, COMMITTED and dead sessions are never modified here.
	// ------------------------------------------------------------

	// No committed object exists. Check whether an active transfer can be
	// carried forward to this newer observation without losing its offset.
	active, activeErr := loadActiveUpload(ctx, tx, req.SourceID, req.RelativePath)

	if activeErr != nil && !errors.Is(activeErr, pgx.ErrNoRows) {
		return result, fmt.Errorf("load active upload: %w", activeErr)
	}

	if activeErr == nil {
		// If the session has expired we update it as expired and later create
		// a new row
		if !active.ExpiresAt.After(now) {
			_, err = tx.Exec(ctx, `
				UPDATE upload_sessions
				SET state = 'EXPIRED', updated_at = $2
				WHERE id = $1 AND state = 'UPLOADING'
			`, active.ID, now)
			if err != nil {
				return result, fmt.Errorf("expire previous upload: %w", err)
			}
		} else if repository.BytesEqual(active.ExpectedSHA256, incoming.SHA256) &&
			active.ExpectedSize == incoming.Size {
			// Same bytes, newer observation. Keep the session, staging key,
			// and durable offset; update only the observation and lease.
			_, err = tx.Exec(ctx, `
				UPDATE upload_sessions
				SET observation_generation = $2,
				    source_mtime_ns = $3,
				    source_ctime_ns = $4,
				    expires_at = $5,
				    updated_at = $6
				WHERE id = $1 AND state = 'UPLOADING'
			`,
				active.ID,
				incoming.Generation,
				incoming.MtimeNS,
				incoming.CtimeNS,
				now.Add(sessionTTL),
				now,
			)
			if err != nil {
				return result, fmt.Errorf("advance upload observation: %w", err)
			}

			active.ObservationGeneration = incoming.Generation
			active.SourceMTimeNs = incoming.MtimeNS
			active.SourceCTimeNs = incoming.CtimeNS
			active.ExpiresAt = now.Add(sessionTTL)
			active.UpdatedAt = now

			result.Disposition = ingestion.InitUploadResumedSession
			result.Session = &active

			if err := tx.Commit(ctx); err != nil {
				return ingestion.InitUploadResult{}, fmt.Errorf("commit upload initialization: %w", err)
			}
			return result, nil
		} else {
			if err := retireActiveUpload(ctx, tx, req.SourceID, req.RelativePath, now); err != nil {
				return result, err
			}
		}
	}

	// ------------------------------------------------------------
	// 7. No existing content object: create a fresh upload session.
	//
	// Session identity is a UUID. Staging identity is derived from
	// that UUID. Both are new for every new transfer attempt.
	// ------------------------------------------------------------

	// Create a new session. The staging key is unique and stable for the
	// lifetime of this session.
	sessionID := uuid.New().String()
	stagingKey := "staging/" + sessionID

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
		ExpiresAt:             now.Add(sessionTTL),
		CreatedAt:             now,
		UpdatedAt:             now,
	}

	_, err = tx.Exec(ctx, `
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
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,0,$10,'UPLOADING',$11,$12,$12)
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
		session.ExpiresAt,
		now,
	)
	if err != nil {
		return result, fmt.Errorf("insert upload session: %w", err)
	}

	result.Disposition = ingestion.InitUploadNewSession
	result.Session = &session

	if err := tx.Commit(ctx); err != nil {
		return ingestion.InitUploadResult{}, fmt.Errorf("commit upload initialization: %w", err)
	}

	return result, nil

}

func (r *UploadSessionRepo) GetForUpload(ctx context.Context, params ingestion.GetUploadSessionParams) (ingestion.UploadSession, error) {
	if err := repository.ValidateUploadSessionIdentity(params.AgentID, params.SessionID); err != nil {
		return ingestion.UploadSession{}, err
	}

	session, err := scanUploadSession(r.db.QueryRow(ctx, `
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
		WHERE id = $1
		  AND agent_id = $2
	`, params.SessionID, params.AgentID))

	if errors.Is(err, pgx.ErrNoRows) {
		// Do not reveal whether the session exists but belongs to
		// another agent.
		return ingestion.UploadSession{}, ingestion.ErrUploadSessionNotFound
	}
	if err != nil {
		return ingestion.UploadSession{}, fmt.Errorf(
			"get upload session: %w", err,
		)
	}

	return session, nil
}

func (r *UploadSessionRepo) AdvanceOffset(ctx context.Context, params ingestion.AdvanceUploadOffsetParams, now time.Time) error {
	if err := repository.ValidateAdvanceUploadOffsetParams(params); err != nil {
		return err
	}

	// This is the actual CAS operation.
	//
	// The offset advances only when:
	// - the session belongs to the authenticated agent;
	// - the session is still UPLOADING;
	// - its lease has not expired;
	// - the stored offset equals the caller's expected offset;
	// - the new offset does not exceed the expected file size.
	tag, err := r.db.Exec(ctx, `
		UPDATE upload_sessions
		SET durable_offset = $1,
		    updated_at = $2
		WHERE id = $3
		  AND agent_id = $4
		  AND state = 'UPLOADING'
		  AND expires_at > $2
		  AND durable_offset = $5
		  AND $1 <= expected_size
	`,
		params.NewOffset,
		now,
		params.SessionID,
		params.AgentID,
		params.ExpectedOffset,
	)
	if err != nil {
		return fmt.Errorf("advance upload durable offset: %w", err)
	}

	if tag.RowsAffected() == 1 {
		return nil
	}

	// The CAS failed. Inspect the current session to return a useful,
	// stable application error instead of treating every conflict
	// as a generic database failure.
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
		_, expireErr := r.db.Exec(ctx, `
			UPDATE upload_sessions
			SET state = 'EXPIRED',
			    updated_at = $1
			WHERE id = $2
			  AND agent_id = $3
			  AND state = 'UPLOADING'
			  AND expires_at <= $1
		`, now, params.SessionID, params.AgentID)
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

	// A concurrent state/lease change may have happened between the
	// failed CAS and this inspection.
	return ingestion.ErrUploadSessionNotActive
}

func retireActiveUpload(
	ctx context.Context,
	tx pgx.Tx,
	sourceID string,
	relativePath string,
	now time.Time,
) error {
	_, err := tx.Exec(ctx, `
		UPDATE upload_sessions
		SET state = CASE
				WHEN expires_at <= $3 THEN 'EXPIRED'
				ELSE 'SUPERSEDED'
			END,
			updated_at = $3
		WHERE source_id = $1
		  AND relative_path = $2
		  AND state = 'UPLOADING'
	`, sourceID, relativePath, now)

	if err != nil {
		return fmt.Errorf("retire active upload session: %w", err)
	}
	return nil
}

func loadActiveUpload(
	ctx context.Context,
	tx pgx.Tx,
	sourceID string,
	relativePath string,
) (ingestion.UploadSession, error) {
	return scanUploadSession(tx.QueryRow(ctx, `
		SELECT
			id, agent_id, source_id, relative_path,
			observation_generation, expected_size, expected_sha256,
			source_mtime_ns, source_ctime_ns, durable_offset,
			staging_key, state, last_error_code, last_error_message,
			expires_at, created_at, updated_at
		FROM upload_sessions
		WHERE source_id = $1
		  AND relative_path = $2
		  AND state = 'UPLOADING'
		FOR UPDATE
	`, sourceID, relativePath))
}

func loadSessionByGeneration(
	ctx context.Context,
	tx pgx.Tx,
	sourceID string,
	relativePath string,
	generation int64,
) (ingestion.UploadSession, error) {
	return scanUploadSession(tx.QueryRow(ctx, `
		SELECT
			id, agent_id, source_id, relative_path,
			observation_generation, expected_size, expected_sha256,
			source_mtime_ns, source_ctime_ns, durable_offset, staging_key, 
			state, last_error_code, last_error_message,
			expires_at, created_at, updated_at
		FROM upload_sessions
		WHERE source_id = $1
		  AND relative_path = $2
		  AND observation_generation = $3
		FOR UPDATE
	`, sourceID, relativePath, generation))
}

func scanUploadSession(row pgx.Row) (ingestion.UploadSession, error) {
	var s ingestion.UploadSession
	var state string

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
		&s.ExpiresAt,
		&s.CreatedAt,
		&s.UpdatedAt,
	)
	if err != nil {
		return s, err
	}

	s.State = ingestion.UploadState(state)
	return s, nil
}

func (r *UploadSessionRepo) GetByID(ctx context.Context, id string) (ingestion.UploadSession, error) {
	row := r.db.QueryRow(ctx, `
		SELECT
			id::text, agent_id::text, source_id::text, relative_path,
			observation_generation, expected_size, expected_sha256,
			source_mtime_ns, source_ctime_ns, durable_offset, staging_key,
			state, last_error_code, last_error_message,
			expires_at, created_at, updated_at
		FROM upload_sessions
		WHERE id = $1::uuid
	`, id)

	s, err := scanUploadSession(row)
	if errors.Is(err, pgx.ErrNoRows) {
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
		argIdx  = 1
	)
	if filter.SourceID != "" {
		clauses = append(clauses, fmt.Sprintf("source_id = $%d::uuid", argIdx))
		args = append(args, filter.SourceID)
		argIdx++
	}
	if filter.AgentID != "" {
		clauses = append(clauses, fmt.Sprintf("agent_id = $%d::uuid", argIdx))
		args = append(args, filter.AgentID)
		argIdx++
	}
	if filter.Status != nil {
		clauses = append(clauses, fmt.Sprintf("state = $%d", argIdx))
		args = append(args, string(*filter.Status))
		argIdx++
	}
	if filter.Cursor != "" {
		t, id, err := repository.DecodeTimeIDCursor(filter.Cursor)
		if err != nil {
			return ingestion.ListUploadsResult{}, err
		}
		clauses = append(clauses, fmt.Sprintf("(created_at, id) < ($%d, $%d::uuid)", argIdx, argIdx+1))
		args = append(args, t, id)
		argIdx += 2
	}

	where := ""
	if len(clauses) > 0 {
		where = "WHERE " + strings.Join(clauses, " AND ")
	}
	args = append(args, limit+1)

	query := fmt.Sprintf(`
		SELECT
			id::text, agent_id::text, source_id::text, relative_path,
			observation_generation, expected_size, expected_sha256,
			source_mtime_ns, source_ctime_ns, durable_offset, staging_key,
			state, last_error_code, last_error_message,
			expires_at, created_at, updated_at
		FROM upload_sessions
		%s
		ORDER BY created_at DESC, id DESC
		LIMIT $%d
	`, where, argIdx)

	rows, err := r.db.Query(ctx, query, args...)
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
