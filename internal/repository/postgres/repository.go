package postgres

import (
	"errors"
	"fmt"

	"github.com/ashrixlabs/magnetar/internal/repository"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

func NewRepositories(db *pgxpool.Pool) (*repository.Repositories, error) {
	if db == nil {
		return nil, errors.New("database cannot be nil")
	}

	return &repository.Repositories{
		Agents:         &AgentRepo{db: db},
		AgentConfigs:   &AgentConfigRepo{db: db},
		Sources:        &SourceRepo{db: db},
		UploadSessions: &UploadSessionRepo{db: db},
		ContentObjects: &ContentObjectRepo{db: db},
		Versions:       &IngestedVersionRepo{db: db},
	}, nil
}

func affectedOne(result pgconn.CommandTag, operation string) error {
	n := result.RowsAffected()

	if n == 0 {
		return repository.ErrNotFound
	}
	if n > 1 {
		return fmt.Errorf("%s: expected one affected row, got %d", operation, n)
	}
	return nil
}
