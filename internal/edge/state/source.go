package state

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
)

type Source struct {
	ID             string
	RootPath       string
	ScanInterval   int64
	MaxFileSize    int64
	Enabled        bool
	ConfigRevision int64
	UpdatedAt      int64
}

func (s *Store) UpsertSource(ctx context.Context, src Source) error {
	if src.ID == "" || src.RootPath == "" {
		return errors.New("source ID and root path are required")
	}

	if src.ScanInterval <= 0 || src.MaxFileSize <= 0 {
		return errors.New("invalid source configuration")
	}

	if src.ConfigRevision <= 0 {
		return errors.New("config revision must be positive")
	}

	src.UpdatedAt = now()

	result, err := s.db.ExecContext(ctx, `
		INSERT INTO sources (
			id, root_path, scan_interval,
			max_file_size, enabled, config_revision, updated_at
		)
		VALUES (?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(id) DO UPDATE SET
			root_path = excluded.root_path,
			scan_interval = excluded.scan_interval,
			max_file_size = excluded.max_file_size,
			enabled = excluded.enabled,
			config_revision = excluded.config_revision,
			updated_at = excluded.updated_at
		WHERE excluded.config_revision > sources.config_revision
	`,
		src.ID,
		src.RootPath,
		src.ScanInterval,
		src.MaxFileSize,
		src.Enabled,
		src.ConfigRevision,
		src.UpdatedAt,
	)
	if err != nil {
		return fmt.Errorf("upsert source: %w", err)
	}

	rows, err := result.RowsAffected()
	if err != nil {
		return err
	}

	if rows == 0 {
		var revision int64
		err := s.db.QueryRowContext(ctx,
			`SELECT config_revision FROM sources WHERE id = ?`,
			src.ID,
		).Scan(&revision)

		if err == nil && revision >= src.ConfigRevision {
			if revision == src.ConfigRevision {
				return nil // Idempotent replay.
			}
			return ErrStaleRevision
		}
		if err != nil {
			return err
		}
	}

	return nil
}

func (s *Store) GetSource(ctx context.Context, id string) (Source, error) {
	var src Source
	var enabled int

	err := s.db.QueryRowContext(ctx, `
		SELECT id, root_path, scan_interval,
			max_file_size, enabled, config_revision, updated_at
		FROM sources
		WHERE id = ?
	`, id).Scan(
		&src.ID,
		&src.RootPath,
		&src.ScanInterval,
		&src.MaxFileSize,
		&enabled,
		&src.ConfigRevision,
		&src.UpdatedAt,
	)

	if errors.Is(err, sql.ErrNoRows) {
		return Source{}, ErrNotFound
	}
	if err != nil {
		return Source{}, fmt.Errorf("get source: %w", err)
	}

	src.Enabled = enabled == 1
	return src, nil
}

func (s *Store) ListSources(ctx context.Context) ([]Source, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT id, root_path, scan_interval,
			max_file_size, enabled, config_revision, updated_at
		FROM sources
		ORDER BY id
	`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var sources []Source

	for rows.Next() {
		var src Source
		var enabled int

		if err := rows.Scan(
			&src.ID,
			&src.RootPath,
			&src.ScanInterval,
			&src.MaxFileSize,
			&enabled,
			&src.ConfigRevision,
			&src.UpdatedAt,
		); err != nil {
			return nil, err
		}

		src.Enabled = enabled == 1
		sources = append(sources, src)
	}

	return sources, rows.Err()
}

func (s *Store) DeleteSource(ctx context.Context, id string) error {
	result, err := s.db.ExecContext(ctx,
		`DELETE FROM sources WHERE id = ?`, id,
	)
	if err != nil {
		return fmt.Errorf("delete source: %w", err)
	}

	rows, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if rows == 0 {
		return ErrNotFound
	}

	return nil
}
