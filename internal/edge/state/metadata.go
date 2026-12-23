package state

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
)

func (s *Store) SetMetadata(ctx context.Context, key, value string) error {
	if key == "" {
		return errors.New("metadata key is required")
	}

	_, err := s.db.ExecContext(ctx, `
		INSERT INTO metadata (key, value)
		VALUES (?, ?)
		ON CONFLICT(key) DO UPDATE SET
			value = excluded.value
	`, key, value)

	if err != nil {
		return fmt.Errorf("set metadata: %w", err)
	}

	return nil
}

func (s *Store) GetMetadata(
	ctx context.Context,
	key string,
) (string, error) {
	var value string

	err := s.db.QueryRowContext(ctx, `
		SELECT value FROM metadata WHERE key = ?
	`, key).Scan(&value)

	if err == sql.ErrNoRows {
		return "", ErrNotFound
	}

	if err != nil {
		return "", fmt.Errorf("get metadata: %w", err)
	}

	return value, nil
}

func (s *Store) DeleteMetadata(
	ctx context.Context,
	key string,
) error {
	result, err := s.db.ExecContext(ctx,
		`DELETE FROM metadata WHERE key = ?`, key,
	)
	if err != nil {
		return fmt.Errorf("delete metadata: %w", err)
	}

	return requireOneRow(result, ErrNotFound)
}
