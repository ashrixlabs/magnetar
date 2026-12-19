package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"sync"

	"github.com/ashrixlabs/magnetar/internal/ingestion"
	"github.com/ashrixlabs/magnetar/internal/repository"
	"github.com/google/uuid"
)

type IngestedVersionRepo struct {
	db      *sql.DB
	writeMu *sync.Mutex
}

func NewIngestedVersionRepo(db *sql.DB) *IngestedVersionRepo {
	return &IngestedVersionRepo{db: db}
}

func (r *IngestedVersionRepo) Commit(ctx context.Context, params ingestion.CommitVersionParams) error {
	if err := repository.ValidateCommitPromotionParams(params); err != nil {
		return err
	}

	return withWriteTx(ctx, r.db, r.writeMu, func(tx *sql.Tx) error {
		var (
			state          string
			agentID        string
			sourceID       string
			relativePath   string
			generation     int64
			expectedSize   int64
			expectedSHA256 []byte
			sourceMtimeNS  int64
			sourceCtimeNS  int64
		)

		err := tx.QueryRowContext(ctx, `
			SELECT
				state,
				agent_id,
				source_id,
				relative_path,
				observation_generation,
				expected_size,
				expected_sha256,
				source_mtime_ns,
				source_ctime_ns
			FROM upload_sessions
			WHERE id = ?
		`, params.SessionID).Scan(
			&state,
			&agentID,
			&sourceID,
			&relativePath,
			&generation,
			&expectedSize,
			&expectedSHA256,
			&sourceMtimeNS,
			&sourceCtimeNS,
		)
		if err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				return fmt.Errorf(
					"commit promotion: upload session %s not found",
					params.SessionID,
				)
			}
			return fmt.Errorf("read promotion session: %w", err)
		}

		if agentID != params.AgentID ||
			sourceID != params.SourceID ||
			relativePath != params.RelativePath ||
			generation != params.ObservationGeneration ||
			expectedSize != params.SizeBytes ||
			sourceMtimeNS != params.SourceMtimeNS ||
			sourceCtimeNS != params.SourceCtimeNS ||
			!repository.BytesEqual(expectedSHA256, params.ContentSHA256) {
			return ingestion.ErrPromotionConflict
		}

		if state == string(ingestion.UploadStateCommitted) {
			if err := verifyContentObject(ctx, tx, params); err != nil {
				return err
			}
			return verifyCommittedVersion(ctx, tx, params)
		}

		if state != string(ingestion.UploadStateStaged) {
			return ingestion.ErrSessionNotStaged
		}

		if err := insertOrVerifyContentObject(ctx, tx, params); err != nil {
			return err
		}
		if err := insertOrVerifyIngestedVersion(ctx, tx, params); err != nil {
			return err
		}

		result, err := tx.ExecContext(ctx, `
			UPDATE upload_sessions
			SET state = 'COMMITTED', updated_at = ?
			WHERE id = ? AND state = 'STAGED'
		`, formatTime(params.Now), params.SessionID)
		if err != nil {
			return fmt.Errorf("mark upload session committed: %w", err)
		}

		rowsAffected, err := result.RowsAffected()
		if err != nil {
			return fmt.Errorf("read committed session rows affected: %w", err)
		}
		if rowsAffected != 1 {
			return ingestion.ErrSessionNotStaged
		}

		return nil
	})
}

func insertOrVerifyContentObject(
	ctx context.Context,
	tx *sql.Tx,
	params ingestion.CommitVersionParams,
) error {
	_, err := tx.ExecContext(ctx, `
		INSERT INTO content_objects (
			content_sha256,
			size_bytes,
			object_key
		)
		VALUES (?, ?, ?)
		ON CONFLICT (content_sha256) DO NOTHING
	`, params.ContentSHA256, params.SizeBytes, params.ObjectKey)
	if err != nil {
		return fmt.Errorf("insert content object: %w", err)
	}

	var (
		sizeBytes int64
		objectKey string
	)
	err = tx.QueryRowContext(ctx, `
		SELECT size_bytes, object_key
		FROM content_objects
		WHERE content_sha256 = ?
	`, params.ContentSHA256).Scan(&sizeBytes, &objectKey)
	if err != nil {
		return fmt.Errorf("verify content object record: %w", err)
	}
	if sizeBytes != params.SizeBytes || objectKey != params.ObjectKey {
		return ingestion.ErrPromotionConflict
	}
	return nil
}

func insertOrVerifyIngestedVersion(
	ctx context.Context,
	tx *sql.Tx,
	params ingestion.CommitVersionParams,
) error {
	_, err := tx.ExecContext(ctx, `
		INSERT INTO ingested_versions (
			id,
			source_id,
			relative_path,
			observation_generation,
			content_sha256,
			size_bytes,
			source_mtime_ns,
			source_ctime_ns,
			session_id,
			committed_at
		)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT (
			source_id,
			relative_path,
			observation_generation
		) DO NOTHING
	`,
		uuid.NewString(),
		params.SourceID,
		params.RelativePath,
		params.ObservationGeneration,
		params.ContentSHA256,
		params.SizeBytes,
		params.SourceMtimeNS,
		params.SourceCtimeNS,
		params.SessionID,
		formatTime(params.Now),
	)
	if err != nil {
		return fmt.Errorf("insert ingested version: %w", err)
	}
	return verifyCommittedVersion(ctx, tx, params)
}

func verifyCommittedVersion(
	ctx context.Context,
	tx *sql.Tx,
	params ingestion.CommitVersionParams,
) error {
	var (
		sessionID     sql.NullString
		contentSHA256 []byte
		sizeBytes     int64
		sourceMtimeNS int64
		sourceCtimeNS int64
	)
	err := tx.QueryRowContext(ctx, `
		SELECT
			session_id,
			content_sha256,
			size_bytes,
			source_mtime_ns,
			source_ctime_ns
		FROM ingested_versions
		WHERE source_id = ?
		  AND relative_path = ?
		  AND observation_generation = ?
	`,
		params.SourceID,
		params.RelativePath,
		params.ObservationGeneration,
	).Scan(
		&sessionID,
		&contentSHA256,
		&sizeBytes,
		&sourceMtimeNS,
		&sourceCtimeNS,
	)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return ingestion.ErrPromotionConflict
		}
		return fmt.Errorf("verify ingested version: %w", err)
	}

	if !sessionID.Valid ||
		sessionID.String != params.SessionID ||
		!repository.BytesEqual(contentSHA256, params.ContentSHA256) ||
		sizeBytes != params.SizeBytes ||
		sourceMtimeNS != params.SourceMtimeNS ||
		sourceCtimeNS != params.SourceCtimeNS {
		return ingestion.ErrPromotionConflict
	}
	return nil
}

func verifyContentObject(
	ctx context.Context,
	tx *sql.Tx,
	params ingestion.CommitVersionParams,
) error {
	var (
		sizeBytes int64
		objectKey string
	)
	err := tx.QueryRowContext(ctx, `
		SELECT size_bytes, object_key
		FROM content_objects
		WHERE content_sha256 = ?
	`, params.ContentSHA256).Scan(&sizeBytes, &objectKey)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return ingestion.ErrPromotionConflict
		}
		return fmt.Errorf("verify committed content object: %w", err)
	}
	if sizeBytes != params.SizeBytes || objectKey != params.ObjectKey {
		return ingestion.ErrPromotionConflict
	}
	return nil
}

func (r *IngestedVersionRepo) GetLatest(
	ctx context.Context,
	sourceID string,
	relativePath string,
) (ingestion.IngestedVersion, error) {
	var (
		version     ingestion.IngestedVersion
		committedAt string
	)
	err := r.db.QueryRowContext(ctx, `
		SELECT
			iv.id, 
			iv.source_id, 
			s.agent_id,
			iv.relative_path, 
			iv.session_id,
			iv.observation_generation, 
			iv.content_sha256,
			iv.size_bytes, 
			iv.committed_at
		FROM ingested_versions iv
		JOIN sources s ON s.id = iv.source_id
		WHERE iv.source_id = $1 AND iv.relative_path = $2
		ORDER BY iv.observation_generation DESC
		LIMIT 1
	`, sourceID, relativePath).Scan(
		&version.ID,
		&version.SourceID,
		&version.AgentID,
		&version.RelativePath,
		&version.SessionID,
		&version.ObservationGeneration,
		&version.ContentSHA256,
		&version.SizeBytes,
		&committedAt,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return ingestion.IngestedVersion{}, repository.ErrNotFound
	}
	if err != nil {
		return ingestion.IngestedVersion{}, fmt.Errorf("get latest ingested version: %w", err)
	}

	version.CommittedAt, err = parseTime(committedAt)
	if err != nil {
		return ingestion.IngestedVersion{}, fmt.Errorf("parse ingested version committed_at: %w", err)
	}
	return version, nil
}

func (r *IngestedVersionRepo) ListByPath(
	ctx context.Context,
	sourceID string,
	relativePath string,
	limit int,
) ([]ingestion.IngestedVersion, error) {
	if err := repository.ValidateVersionListLimit(limit); err != nil {
		return nil, err
	}

	rows, err := r.db.QueryContext(ctx, `
		SELECT
			id,
			source_id,
			relative_path,
			observation_generation,
			content_sha256,
			size_bytes,
			committed_at
		FROM ingested_versions
		WHERE source_id = ? AND relative_path = ?
		ORDER BY observation_generation DESC
		LIMIT ?
	`, sourceID, relativePath, limit)
	if err != nil {
		return nil, fmt.Errorf("list ingested versions: %w", err)
	}
	defer rows.Close()

	versions := make([]ingestion.IngestedVersion, 0)
	for rows.Next() {
		var (
			version     ingestion.IngestedVersion
			committedAt string
		)
		if err := rows.Scan(
			&version.ID,
			&version.SourceID,
			&version.RelativePath,
			&version.ObservationGeneration,
			&version.ContentSHA256,
			&version.SizeBytes,
			&committedAt,
		); err != nil {
			return nil, fmt.Errorf("scan ingested version: %w", err)
		}
		version.CommittedAt, err = parseTime(committedAt)
		if err != nil {
			return nil, fmt.Errorf("parse ingested version committed_at: %w", err)
		}
		versions = append(versions, version)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate ingested versions: %w", err)
	}
	return versions, nil
}

func (r *IngestedVersionRepo) GetByID(ctx context.Context, id string) (ingestion.IngestedVersion, error) {
	var (
		version     ingestion.IngestedVersion
		sessionID   sql.NullString
		committedAt string
	)

	err := r.db.QueryRowContext(ctx, `
		SELECT
			v.id,
			v.session_id,
			v.source_id,
			s.agent_id,
			v.relative_path,
			v.observation_generation,
			v.content_sha256,
			v.size_bytes,
			v.committed_at
		FROM ingested_versions v
		JOIN sources s ON s.id = v.source_id
		WHERE v.id = ?
	`, id).Scan(
		&version.ID,
		&sessionID,
		&version.SourceID,
		&version.AgentID,
		&version.RelativePath,
		&version.ObservationGeneration,
		&version.ContentSHA256,
		&version.SizeBytes,
		&committedAt,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return ingestion.IngestedVersion{}, repository.ErrNotFound
	}
	if err != nil {
		return ingestion.IngestedVersion{}, fmt.Errorf("get ingested version: %w", err)
	}
	if sessionID.Valid {
		version.SessionID = &sessionID.String
	}
	version.CommittedAt, err = parseTime(committedAt)
	if err != nil {
		return ingestion.IngestedVersion{}, fmt.Errorf("parse ingested version committed_at: %w", err)
	}
	return version, nil
}

func (r *IngestedVersionRepo) List(ctx context.Context, filter ingestion.ListVersionsFilter) (ingestion.ListVersionsResult, error) {
	limit := repository.ClampLimit(filter.Limit)

	var (
		clauses []string
		args    []any
	)
	if filter.SourceID != "" {
		clauses = append(clauses, "v.source_id = ?")
		args = append(args, filter.SourceID)
	}
	if filter.AgentID != "" {
		clauses = append(clauses, "s.agent_id = ?")
		args = append(args, filter.AgentID)
	}
	if filter.Path != "" {
		clauses = append(clauses, "v.relative_path = ?")
		args = append(args, filter.Path)
	}
	if filter.After != nil {
		clauses = append(clauses, "v.committed_at >= ?")
		args = append(args, formatTime(*filter.After))
	}
	if filter.Before != nil {
		clauses = append(clauses, "v.committed_at <= ?")
		args = append(args, formatTime(*filter.Before))
	}
	if filter.Cursor != "" {
		t, id, err := repository.DecodeTimeIDCursor(filter.Cursor)
		if err != nil {
			return ingestion.ListVersionsResult{}, err
		}
		ts := formatTime(t)
		clauses = append(clauses, "((v.committed_at < ?) OR (v.committed_at = ? AND v.id < ?))")
		args = append(args, ts, ts, id)
	}

	where := ""
	if len(clauses) > 0 {
		where = "WHERE " + strings.Join(clauses, " AND ")
	}
	args = append(args, limit+1)

	query := fmt.Sprintf(`
		SELECT
			v.id,
			v.session_id,
			v.source_id,
			s.agent_id,
			v.relative_path,
			v.observation_generation,
			v.content_sha256,
			v.size_bytes,
			v.committed_at
		FROM ingested_versions v
		JOIN sources s ON s.id = v.source_id
		%s
		ORDER BY v.committed_at DESC, v.id DESC
		LIMIT ?
	`, where)

	rows, err := r.db.QueryContext(ctx, query, args...)
	if err != nil {
		return ingestion.ListVersionsResult{}, fmt.Errorf("list ingested versions: %w", err)
	}
	defer rows.Close()

	items := make([]ingestion.IngestedVersion, 0, limit)
	for rows.Next() {
		var (
			v           ingestion.IngestedVersion
			sessionID   sql.NullString
			committedAt string
		)
		if err := rows.Scan(
			&v.ID,
			&sessionID,
			&v.SourceID,
			&v.AgentID,
			&v.RelativePath,
			&v.ObservationGeneration,
			&v.ContentSHA256,
			&v.SizeBytes,
			&committedAt,
		); err != nil {
			return ingestion.ListVersionsResult{}, fmt.Errorf("scan ingested version: %w", err)
		}
		if sessionID.Valid {
			v.SessionID = &sessionID.String
		}
		if v.CommittedAt, err = parseTime(committedAt); err != nil {
			return ingestion.ListVersionsResult{}, fmt.Errorf("parse ingested version committed_at: %w", err)
		}
		items = append(items, v)
	}
	if err := rows.Err(); err != nil {
		return ingestion.ListVersionsResult{}, fmt.Errorf("iterate ingested versions: %w", err)
	}

	var nextCursor string
	if len(items) > limit {
		items = items[:limit]
		last := items[len(items)-1]
		nextCursor = repository.EncodeTimeIDCursor(last.CommittedAt, last.ID)
	}

	return ingestion.ListVersionsResult{
		Items:      items,
		NextCursor: nextCursor,
	}, nil
}
