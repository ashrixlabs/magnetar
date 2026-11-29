package repository

import (
	"errors"

	"fmt"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

var (
	ErrNotFound = errors.New("repository record not found")
	ErrConflict = errors.New("repository conflict")
)

type Repositories struct {
	Agents         AgentRepository
	AgentConfigs   AgentConfigRepository
	Configs        AgentConfigRepository
	Sources        SourceRepository
	UploadSessions UploadSessionRepository
	ContentObjects ContentObjectRepository
	Versions       IngestedVersionRepository
}

func NewRepositories(db *pgxpool.Pool) (*Repositories, error) {
	if db == nil {
		return nil, errors.New("database cannot be nil")
	}

	return &Repositories{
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
		return ErrNotFound
	}
	if n > 1 {
		return fmt.Errorf("%s: expected one affected row, got %d", operation, n)
	}
	return nil
}
