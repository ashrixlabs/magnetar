package server

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"sync"
	"time"

	"github.com/ashrixlabs/magnetar/internal/agent"
	"github.com/ashrixlabs/magnetar/internal/config"
	"github.com/ashrixlabs/magnetar/internal/ingestion"
	"github.com/ashrixlabs/magnetar/internal/management"
	"github.com/ashrixlabs/magnetar/internal/repository"
	"github.com/ashrixlabs/magnetar/internal/repository/factory"
	"github.com/ashrixlabs/magnetar/internal/storage/s3"
	grpcTransport "github.com/ashrixlabs/magnetar/internal/transport/grpc"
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

	closeDB      func() error
	repositories *repository.Repositories
	storage      *s3.Store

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

	// Initialize DB, migrations, and repositories for configured backend.
	repositories, closeDB, err := factory.Open(ctx, cfg.Database, logger)
	if err != nil {
		return &Server{}, fmt.Errorf("initialize repositories: %w", err)
	}

	// Initialize Storage
	storage, err := s3.InitializeStorage(ctx, s3.Config(cfg.Storage), logger)
	if err != nil {
		_ = closeDB()
		return &Server{}, fmt.Errorf("initialize storage: %w", err)
	}

	// Initialize the Services
	agentService := agent.NewAgentService(repositories.Agents, cfg.Agent)
	managementService := management.NewService(repositories.Agents, repositories.AgentConfigs)
	ingestionService := ingestion.NewUploadService(repositories.UploadSessions, time.Hour)

	managementHandler := grpcTransport.NewManagementHandler(managementService)
	ingestionHandler := grpcTransport.NewIngestionHandler(ingestionService)

	// Transports
	grpcServer := grpcTransport.New(logger, agentService, managementHandler, ingestionHandler)

	srv := &Server{
		config:       cfg,
		logger:       logger,
		closeDB:      closeDB,
		storage:      storage,
		repositories: repositories,
		grpcServer:   grpcServer,
		runDone:      make(chan struct{}),
		shutdownDone: make(chan struct{}),
	}

	srv.listenFn = net.Listen

	return srv, nil
}
