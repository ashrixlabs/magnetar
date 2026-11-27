package server

import (
	"context"
	"fmt"
	"log/slog"
	"sync"

	"github.com/ashrixlabs/magnetar/internal/database"
	"github.com/ashrixlabs/magnetar/internal/repository"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Server represents the Magnetar server application.
//
// It owns the lifecycle of the components initialized by the
// composition root.
type Server struct {
	config Config
	logger *slog.Logger

	mu sync.Mutex

	runStarted      bool
	shutdownStarted bool

	runCancel context.CancelFunc
	runDone   chan struct{}

	shutdownOnce sync.Once
	shutdownDone chan struct{}
	shutdownErr  error

	db           *pgxpool.Pool
	repositories *repository.Repositories

	initializeDBFn func(context.Context) error

	// storage ObjectStorage
	//
	// Future application services:
	//
	// management *management.Service
	// ingestion  *ingestion.Service
	//
	// Future transports:
	//
	// grpcServer *grpcTransport.Server
	// httpServer *httpTransport.Server
	//
	// Future background components:
	//
	// promotion *promotion.Service
	// recovery  *background.Recovery
	// cleanup   *background.Cleanup
}

// NewServer constructs the Magnetar server.
//
// Infrastructure initialization and dependency wiring will be added
// incrementally in subsequent milestones.
func NewServer(cfg Config, logger *slog.Logger) (*Server, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}

	if logger == nil {
		logger = slog.Default()
	}

	srv := &Server{
		config:       cfg,
		logger:       logger,
		runDone:      make(chan struct{}),
		shutdownDone: make(chan struct{}),
	}

	srv.initializeDBFn = srv.initialize

	return srv, nil
}

func (s *Server) initialize(ctx context.Context) error {
	db, err := database.Open(ctx, database.Config{
		DSN:             s.config.Database.DSN,
		MaxOpenConns:    s.config.Database.MaxOpenConns,
		MaxIdleConns:    s.config.Database.MaxIdleConns,
		ConnMaxLifetime: s.config.Database.ConnMaxLifetime.Value(),
		ConnMaxIdleTime: s.config.Database.ConnMaxIdleTime.Value(),
		PingTimeout:     s.config.Database.PingTimeout.Value(),
	})
	if err != nil {
		return fmt.Errorf("initialize PostgreSQL: %w", err)
	}

	migrationCtx, cancel := context.WithTimeout(
		ctx,
		s.config.Database.MigrationTimeout.Value(),
	)
	defer cancel()

	if err := database.Migrate(migrationCtx, db); err != nil {
		db.Close()
		return fmt.Errorf("initialize database schema: %w", err)
	}

	repositories, err := repository.NewRepositories(db)
	if err != nil {
		db.Close()
		return fmt.Errorf("initialize PostgreSQL repositories: %w", err)
	}

	s.db = db
	s.repositories = repositories

	s.logger.Info("PostgreSQL initialized")
	s.logger.Info("database migrations applied")

	return nil
}
