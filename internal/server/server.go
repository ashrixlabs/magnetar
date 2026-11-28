package server

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"sync"

	"github.com/ashrixlabs/magnetar/internal/database"
	"github.com/ashrixlabs/magnetar/internal/repository"
	storageS3 "github.com/ashrixlabs/magnetar/internal/storage/s3"
	grpcTransport "github.com/ashrixlabs/magnetar/internal/transport/grpc"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Server struct {
	config Config
	logger *slog.Logger

	mu sync.Mutex

	runStarted      bool
	shutdownStarted bool

	runCancel context.CancelFunc
	runDone   chan struct{}

	shutdownDone chan struct{}
	shutdownErr  error

	db           *pgxpool.Pool
	repositories *repository.Repositories
	initializeDBFn func(context.Context) error


	storage *storageS3.Store
	initializeStorageFn func(context.Context) error

	// management *management.Service
	// ingestion  *ingestion.Service

	grpcServer *grpcTransport.Server
	listenFn func(network, address string) (net.Listener, error)
	// httpServer *httpTransport.Server
	initializeTransportsFn func() error
	

	// promotion *promotion.Service
	// recovery  *background.Recovery
	// cleanup   *background.Cleanup
}


func NewServer(cfg Config, logger *slog.Logger) (*Server, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}

	srv := &Server{
		config:       cfg,
		logger:       logger,
		runDone:      make(chan struct{}),
		shutdownDone: make(chan struct{}),
	}

	srv.initializeDBFn = srv.initializeDB
	srv.initializeStorageFn = srv.initializeStorage
	srv.initializeTransportsFn = srv.initializeTransports
	srv.listenFn = net.Listen

	return srv, nil
}

func (s *Server) initializeDB(ctx context.Context) error {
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

func (s *Server) initializeStorage(ctx context.Context) error {
	s3Client, err := storageS3.NewClient(ctx, storageS3.Config{
		Endpoint:             s.config.Storage.Endpoint,
		Bucket:               s.config.Storage.Bucket,
		Region:               s.config.Storage.Region,
		AccessKeyID:          s.config.Storage.AccessKeyID,
		SecretAccessKey:      s.config.Storage.SecretAccessKey,
		UsePathStyle:         s.config.Storage.UsePathStyle,
		MultipartPartSize:    s.config.Storage.MultipartPartSize,
		MultipartConcurrency: s.config.Storage.MultipartConcurrency,
	})

	if err != nil {
		return fmt.Errorf("initialize object storage client: %w", err)
	}

	if err := s3Client.CheckBucket(ctx); err != nil {
		return fmt.Errorf("validate object storage bucket: %w", err)
	}

	objectStore, err := storageS3.NewStore(s3Client)
	if err != nil {
		return fmt.Errorf("initialize object storage: %w", err)
	}

	s.storage = objectStore

	s.logger.Info("Object Storage initialized")

	return nil
}


func (s *Server) initializeTransports() error {
	if s.repositories == nil {
		return errors.New("repositories not initialized")
	}

	s.grpcServer = grpcTransport.New(
		s.logger,
		s.repositories.Agents,
	)

	// Http Management Server

	return nil
}