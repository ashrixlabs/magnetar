
package state

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
)

type FileState string

const (
	StateDiscovered           FileState = "DISCOVERED"
	StateInitializing         FileState = "INITIALIZING"
	StateUploading            FileState = "UPLOADING"
	StateFinalizing           FileState = "FINALIZING"
	StateFinalizeAcknowledged FileState = "FINALIZE_ACKNOWLEDGED"
	StateServerCommitted      FileState = "SERVER_COMMITTED"
	StateFailed               FileState = "FAILED"
)

type File struct {
	SourceID      string
	RelativePath  string
	Generation    int64

	Size          int64
	MtimeNS       int64
	CtimeNS       int64
	SHA256        []byte

	State         FileState
	SessionID     string
	DurableOffset int64

	Attempts      int64
	NextAttemptAt sql.NullInt64
	LastError     string

	UpdatedAt     int64
}

// ObserveFile inserts a new observation or advances its generation
// when the observed file fingerprint changes.
func (s *Store) ObserveFile(ctx context.Context, file File) (File, error) {
	if file.SourceID == "" || file.RelativePath == "" {
		return File{}, errors.New("source ID and relative path are required")
	}

	if file.Size < 0 {
		return File{}, errors.New("file size cannot be negative")
	}

	if len(file.SHA256) != 0 && len(file.SHA256) != 32 {
		return File{}, errors.New("sha256 must contain 32 bytes")
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return File{}, err
	}
	defer tx.Rollback()

	var existing File

	err = tx.QueryRowContext(ctx, `
		SELECT generation, size, mtime_ns, ctime_ns, sha256,
			state, session_id, durable_offset, attempts,
			next_attempt_at, last_error, updated_at
		FROM files
		WHERE source_id = ? AND relative_path = ?
	`, file.SourceID, file.RelativePath).Scan(
		&existing.Generation,
		&existing.Size,
		&existing.MtimeNS,
		&existing.CtimeNS,
		&existing.SHA256,
		&existing.State,
		&existing.SessionID,
		&existing.DurableOffset,
		&existing.Attempts,
		&existing.NextAttemptAt,
		&existing.LastError,
		&existing.UpdatedAt,
	)

	switch {
	case errors.Is(err, sql.ErrNoRows):
		file.Generation = 1
		file.State = StateDiscovered
		file.UpdatedAt = now()

		_, err = tx.ExecContext(ctx, `
			INSERT INTO files (
				source_id, relative_path, generation,
				size, mtime_ns, ctime_ns, sha256,
				state, updated_at
			)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
		`,
			file.SourceID,
			file.RelativePath,
			file.Generation,
			file.Size,
			file.MtimeNS,
			file.CtimeNS,
			nullableHash(file.SHA256),
			file.State,
			file.UpdatedAt,
		)
		if err != nil {
			return File{}, fmt.Errorf("insert observation: %w", err)
		}

	case err != nil:
		return File{}, fmt.Errorf("read existing observation: %w", err)

	default:
		file.Generation = existing.Generation

		// No fingerprint change: retain current upload state.
		if existing.Size == file.Size &&
			existing.MtimeNS == file.MtimeNS &&
			existing.CtimeNS == file.CtimeNS &&
			bytes.Equal(existing.SHA256, file.SHA256) {
			file.State = existing.State
			file.SessionID = existing.SessionID
			file.DurableOffset = existing.DurableOffset
			file.Attempts = existing.Attempts
			file.NextAttemptAt = existing.NextAttemptAt
			file.LastError = existing.LastError
			file.UpdatedAt = existing.UpdatedAt

			if err := tx.Commit(); err != nil {
				return File{}, err
			}
			return file, nil
		}

		// New fingerprint: advance generation and reset upload state.
		file.Generation++
		file.State = StateDiscovered
		file.SessionID = ""
		file.DurableOffset = 0
		file.Attempts = 0
		file.NextAttemptAt = sql.NullInt64{}
		file.LastError = ""
		file.UpdatedAt = now()

		_, err = tx.ExecContext(ctx, `
			UPDATE files SET
				generation = ?,
				size = ?,
				mtime_ns = ?,
				ctime_ns = ?,
				sha256 = ?,
				state = ?,
				session_id = '',
				durable_offset = 0,
				attempts = 0,
				next_attempt_at = NULL,
				last_error = '',
				updated_at = ?
			WHERE source_id = ?
			  AND relative_path = ?
			  AND generation = ?
		`,
			file.Generation,
			file.Size,
			file.MtimeNS,
			file.CtimeNS,
			nullableHash(file.SHA256),
			file.State,
			file.UpdatedAt,
			file.SourceID,
			file.RelativePath,
			existing.Generation,
		)
		if err != nil {
			return File{}, fmt.Errorf("advance observation generation: %w", err)
		}
	}

	if err := tx.Commit(); err != nil {
		return File{}, fmt.Errorf("commit observation: %w", err)
	}

	return file, nil
}

func nullableHash(hash []byte) any {
	if len(hash) == 0 {
		return nil
	}
	return hash
}

func (s *Store) GetFile(
	ctx context.Context,
	sourceID, relativePath string,
) (File, error) {
	var file File

	err := s.db.QueryRowContext(ctx, `
		SELECT source_id, relative_path, generation,
			size, mtime_ns, ctime_ns, sha256,
			state, session_id, durable_offset,
			attempts, next_attempt_at, last_error, updated_at
		FROM files
		WHERE source_id = ? AND relative_path = ?
	`, sourceID, relativePath).Scan(
		&file.SourceID,
		&file.RelativePath,
		&file.Generation,
		&file.Size,
		&file.MtimeNS,
		&file.CtimeNS,
		&file.SHA256,
		&file.State,
		&file.SessionID,
		&file.DurableOffset,
		&file.Attempts,
		&file.NextAttemptAt,
		&file.LastError,
		&file.UpdatedAt,
	)

	if errors.Is(err, sql.ErrNoRows) {
		return File{}, ErrNotFound
	}
	if err != nil {
		return File{}, fmt.Errorf("get file: %w", err)
	}

	return file, nil
}

func (s *Store) ListFiles(ctx context.Context, sourceID string) ([]File, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT source_id, relative_path, generation,
			size, mtime_ns, ctime_ns, sha256,
			state, session_id, durable_offset,
			attempts, next_attempt_at, last_error, updated_at
		FROM files
		WHERE source_id = ?
		ORDER BY relative_path
	`, sourceID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var files []File

	for rows.Next() {
		var file File

		if err := rows.Scan(
			&file.SourceID,
			&file.RelativePath,
			&file.Generation,
			&file.Size,
			&file.MtimeNS,
			&file.CtimeNS,
			&file.SHA256,
			&file.State,
			&file.SessionID,
			&file.DurableOffset,
			&file.Attempts,
			&file.NextAttemptAt,
			&file.LastError,
			&file.UpdatedAt,
		); err != nil {
			return nil, err
		}

		files = append(files, file)
	}

	return files, rows.Err()
}

// ListDueFiles returns observations ready for initial upload or retry.
func (s *Store) ListDueFiles(ctx context.Context, limit int) ([]File, error) {
	if limit <= 0 {
		return nil, errors.New("limit must be positive")
	}

	rows, err := s.db.QueryContext(ctx, `
		SELECT source_id, relative_path, generation,
			size, mtime_ns, ctime_ns, sha256,
			state, session_id, durable_offset,
			attempts, next_attempt_at, last_error, updated_at
		FROM files
		WHERE state = 'DISCOVERED'
		   OR (
				state = 'FAILED'
				AND (next_attempt_at IS NULL OR next_attempt_at <= ?)
		   )
		ORDER BY updated_at
		LIMIT ?
	`, now(), limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var files []File

	for rows.Next() {
		var file File
		if err := rows.Scan(
			&file.SourceID,
			&file.RelativePath,
			&file.Generation,
			&file.Size,
			&file.MtimeNS,
			&file.CtimeNS,
			&file.SHA256,
			&file.State,
			&file.SessionID,
			&file.DurableOffset,
			&file.Attempts,
			&file.NextAttemptAt,
			&file.LastError,
			&file.UpdatedAt,
		); err != nil {
			return nil, err
		}
		files = append(files, file)
	}

	return files, rows.Err()
}


func (s *Store) ListRecoverableFiles(
    ctx context.Context,
    limit int,
) ([]File, error) {
	if limit <= 0 {
		return nil, errors.New("limit must be positive")
	}

	rows, err := s.db.QueryContext(ctx, `
		SELECT source_id, relative_path, generation,
			size, mtime_ns, ctime_ns, sha256,
			state, session_id, durable_offset,
			attempts, next_attempt_at, last_error, updated_at
		FROM files
		WHERE state IN (
			'INITIALIZING',
			'UPLOADING',
			'FINALIZING',
			'FINALIZE_ACKNOWLEDGED'
		)
		ORDER BY updated_at
		LIMIT ?
	`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var files []File

	for rows.Next() {
		var file File

		if err := rows.Scan(
			&file.SourceID,
			&file.RelativePath,
			&file.Generation,
			&file.Size,
			&file.MtimeNS,
			&file.CtimeNS,
			&file.SHA256,
			&file.State,
			&file.SessionID,
			&file.DurableOffset,
			&file.Attempts,
			&file.NextAttemptAt,
			&file.LastError,
			&file.UpdatedAt,
		); err != nil {
			return nil, err
		}

		files = append(files, file)
	}

	return files, rows.Err()
}
