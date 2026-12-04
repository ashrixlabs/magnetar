package postgres

import (
	"context"
	"fmt"

	"github.com/ashrixlabs/magnetar/internal/ingestion"
)

func (r *UploadSessionRepo) ListStaged(ctx context.Context, limit int) ([]ingestion.UploadSession, error) {
	if limit <= 0 {
		return nil, fmt.Errorf("list staged uploads: limit must be positive")
	}
	const query = `
		SELECT
			id::text,
			agent_id::text,
			source_id::text,
			relative_path,
			observation_generation,
			expected_size,
			expected_sha256,
			source_mtime_ns,
			source_ctime_ns,
			staging_key
		FROM upload_sessions
		WHERE state = 'STAGED'
		ORDER BY created_at ASC, id ASC
		LIMIT $1
	`
	rows, err := r.db.Query(ctx, query, limit)
	if err != nil {
		return nil, fmt.Errorf("list staged uploads: %w", err)
	}
	defer rows.Close()

	uploads := make([]ingestion.UploadSession, 0)

	for rows.Next() {
		var upload ingestion.UploadSession

		if err := rows.Scan(
			&upload.ID,
			&upload.AgentID,
			&upload.SourceID,
			&upload.RelativePath,
			&upload.ObservationGeneration,
			&upload.ExpectedSize,
			&upload.ExpectedSHA256,
			&upload.SourceMTimeNs,
			&upload.SourceCTimeNs,
			&upload.StagingKey,
		); err != nil {
			return nil, fmt.Errorf("scan staged upload: %w", err)
		}

		uploads = append(uploads, upload)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate staged uploads: %w", err)
	}

	return uploads, nil
}
