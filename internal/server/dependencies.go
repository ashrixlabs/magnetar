package server

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"github.com/ashrixlabs/magnetar/internal/config"
	"github.com/ashrixlabs/magnetar/internal/repository/factory"
	"github.com/ashrixlabs/magnetar/internal/storage/s3"
	"github.com/ashrixlabs/magnetar/internal/storage/staging"
)

// Dependencies are the infrastructure the server runs on.
type Dependencies struct {
	Repositories *factory.Repositories

	// CloseDB releases the database.
	CloseDB func() error

	ObjectStore s3.ObjectStore

	// Staging must support List so startup recovery can find orphans.
	Staging staging.Storage
}

// OpenDependencies connects to the real database, S3-compatible store and
// staging directory described by cfg. On error everything opened so far is
// released; on success the caller owns the result (normally the Server).
func OpenDependencies(ctx context.Context, cfg config.Config, logger *slog.Logger) (_ Dependencies, retErr error) {
	var stack cleanupStack
	defer func() {
		if retErr == nil {
			return
		}
		if err := stack.run(); err != nil {
			retErr = errors.Join(retErr, fmt.Errorf("cleanup failed dependency initialization: %w", err))
		}
	}()

	repositories, closeDB, err := factory.Open(ctx, cfg.Database, logger)
	if err != nil {
		return Dependencies{}, fmt.Errorf("initialize repositories: %w", err)
	}
	stack.push("close database", closeDB)

	objects, err := s3.InitializeStorage(ctx, s3.Config(cfg.Storage), logger)
	if err != nil {
		return Dependencies{}, fmt.Errorf("initialize storage: %w", err)
	}

	stagingStorage, err := staging.NewFilesystem(cfg.Staging.Directory)
	if err != nil {
		return Dependencies{}, fmt.Errorf("initialize staging storage: %w", err)
	}
	// stack.push("close staging storage", stagingStorage.Close)

	stack.release()
	return Dependencies{
		Repositories: repositories,
		CloseDB:      closeDB,
		ObjectStore:  objects,
		Staging:      stagingStorage,
	}, nil
}

// Validate reports whether every required dependency is present.
func (d Dependencies) Validate() error {
	if d.Repositories == nil {
		return errors.New("server dependencies: repositories are nil")
	}
	if err := d.Repositories.Validate(); err != nil {
		return fmt.Errorf("server dependencies: %w", err)
	}
	if d.ObjectStore == nil {
		return errors.New("server dependencies: object store is nil")
	}
	if d.Staging == nil {
		return errors.New("server dependencies: staging storage is nil")
	}
	return nil
}

// close releases what the server would own after a successful start.
func (d Dependencies) close() error {
	var err error
	if d.Staging != nil {
		if cerr := d.Staging.Close(); cerr != nil {
			err = errors.Join(err, fmt.Errorf("close staging storage: %w", cerr))
		}
	}
	if d.CloseDB != nil {
		if cerr := d.CloseDB(); cerr != nil {
			err = errors.Join(err, fmt.Errorf("close database: %w", cerr))
		}
	}
	return err
}
