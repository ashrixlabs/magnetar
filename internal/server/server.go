package server

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"sync"

	"github.com/ashrixlabs/magnetar/internal/agent"
	"github.com/ashrixlabs/magnetar/internal/config"
	"github.com/ashrixlabs/magnetar/internal/database"
	"github.com/ashrixlabs/magnetar/internal/management"
	"github.com/ashrixlabs/magnetar/internal/repository"
	"github.com/ashrixlabs/magnetar/internal/storage"
	grpcTransport "github.com/ashrixlabs/magnetar/internal/transport/grpc"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Server struct {
	config config.Config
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
	storage      *storage.Store

	// management *management.Service
	// ingestion  *ingestion.Service

	grpcServer *grpcTransport.Server
	listenFn   func(network, address string) (net.Listener, error)
	// httpServer *httpTransport.Server

	// promotion *promotion.Service
	// recovery  *background.Recovery
	// cleanup   *background.Cleanup
}

func NewServer(ctx context.Context, cfg config.Config, logger *slog.Logger) (*Server, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}

	// Initialize DB and migrations
	db, err := database.InitializeDBAndMigration(ctx, cfg.Database, logger)

	if err != nil {
		return &Server{}, fmt.Errorf("initialize DB/Migration: %w", err)
	}

	// Repositories
	repositories, err := repository.NewRepositories(db)
	if err != nil {
		db.Close()
		return &Server{}, fmt.Errorf("initialize repositories: %w", err)
	}

	// Initialize Storage
	storage, err := storage.InitializeStorage(ctx, storage.Config(cfg.Storage), logger)
	if err != nil {
		db.Close()
		return &Server{}, fmt.Errorf("initialize storage: %w", err)
	}

	// Initialize the Services
	agentService := agent.NewAgentService(repositories.Agents, cfg.Agent)
	managementService := management.NewService(repositories.Agents, repositories.AgentConfigs)
	

	managementHandler := grpcTransport.NewManagementHandler(managementService)
	ingestionHandler := grpcTransport.NewIngestionHandler()



	// Transports
	grpcServer := grpcTransport.New(logger, agentService, managementHandler, ingestionHandler)

	srv := &Server{
		config:       cfg,
		logger:       logger,
		db:           db,
		storage:      storage,
		repositories: repositories,
		grpcServer:   grpcServer,
		runDone:      make(chan struct{}),
		shutdownDone: make(chan struct{}),
	}

	srv.listenFn = net.Listen

	return srv, nil
}

// func (s *Server) initializeTransports() error {
// 	if s.repositories == nil {
// 		return errors.New("repositories not initialized")
// 	}

// 	s.grpcServer = grpcTransport.New(
// 		s.logger,
// 		s.repositories.Agents,
// 	)

// 	// Http Management Server

// 	return nil
// }
