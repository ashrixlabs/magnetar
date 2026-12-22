package state


import (
	"context"
	"database/sql"
	"errors"
	"fmt"
)

const ConfigRevisionKey = "config_revision"

type AgentConfiguration struct {
	Revision int64
	Sources  []Source
}

// ApplyConfiguration atomically applies a complete server configuration.
//
// Sources missing from the new snapshot are disabled, not deleted.
// Existing file observations are preserved.
func (s *Store) ApplyConfiguration(
	ctx context.Context,
	cfg AgentConfiguration,
) error {
	if cfg.Revision <= 0 {
		return errors.New("configuration revision must be positive")
	}

	// Validate and reject duplicate source IDs before opening a transaction.
	seen := make(map[string]struct{}, len(cfg.Sources))

	for _, src := range cfg.Sources {
		if src.ID == "" || src.RootPath == "" {
			return errors.New("source ID and root path are required")
		}

		if src.ScanInterval <= 0 || src.MaxFileSize <= 0 {
			return fmt.Errorf("invalid configuration for source %q", src.ID)
		}

		if _, exists := seen[src.ID]; exists {
			return fmt.Errorf("duplicate source ID %q", src.ID)
		}

		seen[src.ID] = struct{}{}
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin configuration transaction: %w", err)
	}
	defer tx.Rollback()

	var currentRevision int64

	err = tx.QueryRowContext(ctx, `
		SELECT value
		FROM metadata
		WHERE key = ?
	`, ConfigRevisionKey).Scan(&currentRevision)

	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("read configuration revision: %w", err)
	}

	if cfg.Revision < currentRevision {
		return ErrStaleRevision
	}

	// A revision is an immutable snapshot. Replaying it is idempotent.
	if cfg.Revision == currentRevision {
		return nil
	}

	// Disable all currently configured sources.
	if _, err := tx.ExecContext(ctx, `
		UPDATE sources
		SET enabled = 0,
		    config_revision = ?,
		    updated_at = ?
	`, cfg.Revision, now()); err != nil {
		return fmt.Errorf("disable previous sources: %w", err)
	}

	// Apply the new source snapshot.
	for _, src := range cfg.Sources {
		_, err := tx.ExecContext(ctx, `
			INSERT INTO sources (
				id,
				root_path,
				scan_interval,
				max_file_size,
				enabled,
				config_revision,
				updated_at
			)
			VALUES (?, ?, ?, ?, ?, ?, ?)
			ON CONFLICT(id) DO UPDATE SET
				root_path = excluded.root_path,
				scan_interval = excluded.scan_interval,
				max_file_size = excluded.max_file_size,
				enabled = excluded.enabled,
				config_revision = excluded.config_revision,
				updated_at = excluded.updated_at
		`,
			src.ID,
			src.RootPath,
			src.ScanInterval,
			src.MaxFileSize,
			src.Enabled,
			cfg.Revision,
			now(),
		)

		if err != nil {
			return fmt.Errorf("apply source %q: %w", src.ID, err)
		}
	}

	// Persist the global revision in the same transaction.
	_, err = tx.ExecContext(ctx, `
		INSERT INTO metadata (key, value)
		VALUES (?, ?)
		ON CONFLICT(key) DO UPDATE SET
			value = excluded.value
	`, ConfigRevisionKey, fmt.Sprint(cfg.Revision))

	if err != nil {
		return fmt.Errorf("update configuration revision: %w", err)
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit configuration: %w", err)
	}

	return nil
}

// GetConfigRevision returns the last successfully applied revision.
func (s *Store) GetConfigRevision(ctx context.Context) (int64, error) {
	value, err := s.GetMetadata(ctx, ConfigRevisionKey)
	if errors.Is(err, ErrNotFound) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}

	var revision int64

	if _, err := fmt.Sscan(value, &revision); err != nil {
		return 0, fmt.Errorf("parse configuration revision: %w", err)
	}

	return revision, nil
}
