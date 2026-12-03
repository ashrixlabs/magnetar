package server

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"os"
	"path"
	"sync"
	"time"

	"github.com/ashrixlabs/magnetar/internal/agent"
	"github.com/ashrixlabs/magnetar/internal/config"
	"github.com/ashrixlabs/magnetar/internal/ingestion"
	"github.com/ashrixlabs/magnetar/internal/management"
	"github.com/ashrixlabs/magnetar/internal/repository"
	"github.com/ashrixlabs/magnetar/internal/repository/factory"
	"github.com/ashrixlabs/magnetar/internal/storage/s3"
	"github.com/ashrixlabs/magnetar/internal/storage/staging"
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

	// Initialize s3 Storage
	storage, err := s3.InitializeStorage(ctx, s3.Config(cfg.Storage), logger)
	if err != nil {
		_ = closeDB()
		return &Server{}, fmt.Errorf("initialize storage: %w", err)
	}

	// Staging file Storage
	stagingStorage, err := staging.NewFilesystem(path.Join(os.TempDir(), "magnetar"))
	if err != nil {
		_ = closeDB()
		return &Server{}, fmt.Errorf("staging quota storage: %w", err)
	}

	// Upload recovery for resolving inconsistency btw staging file and postgres offset of the files
	recovery := ingestion.NewUploadRecovery(
		repositories.UploadSessions,
		stagingStorage,
	)

	recoveryResult, err := recovery.Recover(ctx)
	if err != nil {
		return &Server{}, fmt.Errorf("recover upload staging: %w", err)
	}

	logger.Info(
		"upload staging recovery completed",
		"scanned_sessions", recoveryResult.ScannedSessions,
		"recovered_sessions", recoveryResult.RecoveredSessions,
		"reset_offsets", recoveryResult.ResetOffsets,
		"truncated_files", recoveryResult.TruncatedFiles,
		"removed_orphans", recoveryResult.RemovedOrphans,
		"staging_bytes", recoveryResult.TotalStagingBytes,
	)



	// BackPressure Config For Ingestion
	ingestionBackpressure, err := ingestion.NewUploadAdmission(
		ingestion.UploadAdmissionConfig{
			MaxConcurrentUploads:  10,
			MaxConcurrentPerAgent: 10,
			MaxConcurrentStaging:  10,
			OperationTimeout:      10,
		}, &ingestion.UploadMetrics{},
	)

	if err != nil {
		_ = closeDB()
		return &Server{}, fmt.Errorf("ingestion backpressure: %w", err)
	}

	// Staging Quota size
	stagingQuota, err := ingestion.NewStagingQuota(2096, 0)

	if err != nil {
		_ = closeDB()
		return &Server{}, fmt.Errorf("staging quota storage: %w", err)
	}

	// Ingestion ingestion service
	ingestionService, err := ingestion.NewIngestionService(
		repositories.UploadSessions,
		ingestionBackpressure,
		10*time.Second,
		stagingQuota,
		stagingStorage,
		10000,
	)

	if err != nil {
		_ = closeDB()
		return &Server{}, fmt.Errorf("staging quota storage: %w", err)
	}

	// Initialize other Services
	agentService := agent.NewAgentService(repositories.Agents, cfg.Agent)
	managementService := management.NewService(repositories.Agents, repositories.AgentConfigs)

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
