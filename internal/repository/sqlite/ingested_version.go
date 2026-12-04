package sqlite

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sync"

	"github.com/ashrixlabs/magnetar/internal/ingestion"
	"github.com/ashrixlabs/magnetar/internal/repository"
	"github.com/google/uuid"
)

type IngestedVersionRepo struct {
	db      *sql.DB
	writeMu *sync.Mutex
}

func (r *IngestedVersionRepo) Commit(ctx context.Context, params ingestion.CommitVersionParams) error {
	if err := validateCommitPromotionParams(params); err != nil {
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
			!bytes.Equal(expectedSHA256, params.ContentSHA256) {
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

func validateCommitPromotionParams(params ingestion.CommitVersionParams) error {
	if params.SessionID == "" || params.AgentID == "" ||
		params.SourceID == "" || params.RelativePath == "" {
		return fmt.Errorf("commit promotion: missing identity fields")
	}
	if params.ObservationGeneration <= 0 {
		return fmt.Errorf("commit promotion: invalid observation generation")
	}
	if params.SizeBytes < 0 {
		return fmt.Errorf("commit promotion: negative size")
	}
	if len(params.ContentSHA256) != 32 {
		return fmt.Errorf("commit promotion: SHA-256 must be 32 bytes")
	}
	if params.ObjectKey == "" {
		return fmt.Errorf("commit promotion: object key is required")
	}
	if params.Now.IsZero() {
		return fmt.Errorf("commit promotion: timestamp is required")
	}
	return nil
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
		!bytes.Equal(contentSHA256, params.ContentSHA256) ||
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
		LIMIT 1
	`, sourceID, relativePath).Scan(
		&version.ID,
		&version.SourceID,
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
	if limit <= 0 {
		return nil, errors.New("version list limit must be positive")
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

var _ repository.IngestedVersionRepository = (*IngestedVersionRepo)(nil)
