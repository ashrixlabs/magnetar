package server

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"os"
	"path"
	"sync"

	"github.com/ashrixlabs/magnetar/internal/agent"
	"github.com/ashrixlabs/magnetar/internal/config"
	"github.com/ashrixlabs/magnetar/internal/ingestion/backpressure"
	ingestion_orchestration "github.com/ashrixlabs/magnetar/internal/ingestion/orchestration"
	"github.com/ashrixlabs/magnetar/internal/ingestion/upload_commit"
	"github.com/ashrixlabs/magnetar/internal/ingestion/upload_recovery"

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

	closeDB        func() error
	repositories   *repository.Repositories
	storage        *s3.Store
	stagingStorage staging.Storage

	grpcServer *grpcTransport.Server
	ingestion  *ingestion_orchestration.IngestionOrchestrationService
	committer  *upload_commit.UploadCommitService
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
		return nil, fmt.Errorf("initialize repositories: %w", err)
	}

	// Initialize s3 Storage
	storage, err := s3.InitializeStorage(ctx, s3.Config(cfg.Storage), logger)
	if err != nil {
		_ = closeDB()
		return nil, fmt.Errorf("initialize storage: %w", err)
	}

	// Staging file Storage
	stagingStorage, err := staging.NewFilesystem(path.Join(os.TempDir(), "magnetar"))
	if err != nil {
		_ = closeDB()
		return nil, fmt.Errorf("staging quota storage: %w", err)
	}

	// Upload recovery for resolving inconsistency btw staging file and postgres offset of the files
	recovery := upload_recovery.NewUploadRecovery(
		repositories.UploadSessions,
		stagingStorage,
	)

	recoveryResult, err := recovery.Recover(ctx)
	if err != nil {
		_ = stagingStorage.Close()
		_ = closeDB()
		return nil, fmt.Errorf("recover upload staging: %w", err)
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

	//===================================================================
	// INGESTION ORCHESTRATION
	// ===================================================================

	// BackPressure Config For Ingestion
	ingestionBackpressure, err := backpressure.NewUploadAdmission(
		backpressure.UploadAdmissionConfig{
			MaxConcurrentUploads:  cfg.Ingestion.MaxConcurrentUploads,
			MaxConcurrentPerAgent: cfg.Ingestion.MaxConcurrentPerAgent,
			MaxConcurrentStaging:  cfg.Ingestion.MaxConcurrentStaging,
			OperationTimeout:      cfg.Ingestion.OperationTimeout.Value(),
		}, nil,
	)

	if err != nil {
		_ = stagingStorage.Close()
		_ = closeDB()
		return nil, fmt.Errorf("ingestion backpressure: %w", err)
	}

	// Staging Quota size
	stagingQuota, err := backpressure.NewStagingQuota(
		cfg.Ingestion.MaxStagingBytes,
		recoveryResult.TotalStagingBytes,
	)

	if err != nil {
		_ = stagingStorage.Close()
		_ = closeDB()
		return nil, fmt.Errorf("staging quota storage: %w", err)
	}

	// Upload Commit Service (Staged to committed)
	committer, err := upload_commit.NewUploadCommitService(
		ctx,
		repositories.Versions,
		repositories.UploadSessions,
		stagingStorage,
		storage,
		cfg.Ingestion.PromotionWorkers,
		cfg.Ingestion.PromotionQueueSize,
		upload_commit.SchedulerConfig{
			BatchSize:     cfg.Ingestion.PromotionBatchSize,
			ScanInterval:  cfg.Ingestion.PromotionScanInterval.Value(),
			RetryInterval: cfg.Ingestion.PromotionRetryInterval.Value(),
		},
	)
	if err != nil {
		_ = stagingStorage.Close()
		_ = closeDB()
		return nil, fmt.Errorf("initialize upload commit service: %w", err)
	}

	// Upload Orchestration
	ingestionService, err := ingestion_orchestration.NewIngestionOrchestrationService(
		ctx,
		repositories.UploadSessions,
		ingestionBackpressure,
		cfg.Ingestion.UploadSessionTTL.Value(),
		stagingStorage,
		stagingQuota,
		cfg.Ingestion.MaxChunkBytes,
		cfg.Ingestion.MaxConcurrentFinalizations,
		cfg.Ingestion.FinalizationQueueSize,
		committer,
	)

	if err != nil {
		committer.Close()
		_ = stagingStorage.Close()
		_ = closeDB()
		return nil, fmt.Errorf("initialize ingestion orchestration service: %w", err)
	}

	// Initialize other Services
	agentService := agent.NewAgentService(repositories.Agents, cfg.Agent)
	managementService := management.NewService(repositories.Agents, repositories.AgentConfigs)

	managementHandler := grpcTransport.NewManagementHandler(managementService)
	ingestionHandler := grpcTransport.NewIngestionHandler(ingestionService)

	// Transports
	grpcServer := grpcTransport.New(logger, agentService, managementHandler, ingestionHandler)

	srv := &Server{
		config:         cfg,
		logger:         logger,
		closeDB:        closeDB,
		storage:        storage,
		stagingStorage: stagingStorage,
		repositories:   repositories,
		grpcServer:     grpcServer,
		ingestion:      ingestionService,
		committer:      committer,
		runDone:        make(chan struct{}),
		shutdownDone:   make(chan struct{}),
	}

	srv.listenFn = net.Listen

	return srv, nil
}
