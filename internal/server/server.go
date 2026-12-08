package server

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"sync"
	"time"

	"github.com/ashrixlabs/magnetar/internal/agent"
	"github.com/ashrixlabs/magnetar/internal/background/cleanup"
	"github.com/ashrixlabs/magnetar/internal/background/reconciliation"
	"github.com/ashrixlabs/magnetar/internal/config"
	"github.com/ashrixlabs/magnetar/internal/ingestion/backpressure"
	"github.com/ashrixlabs/magnetar/internal/ingestion/orchestration"
	"github.com/ashrixlabs/magnetar/internal/ingestion/uploadcommit"
	"github.com/ashrixlabs/magnetar/internal/ingestion/uploadrecovery"
	"github.com/ashrixlabs/magnetar/internal/management"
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
	repositories   *factory.Repositories
	storage        *s3.Store
	stagingStorage staging.Storage

	grpcServer *grpcTransport.Server
	ingestion  *orchestration.IngestionOrchestrationService
	committer  *uploadcommit.UploadCommitService
	listenFn   func(network, address string) (net.Listener, error)
	// httpServer *httpTransport.Server

	cleanup    *cleanup.Worker
	reconciler *reconciliation.Runner // promotion *promotion.Service
	// recovery  *background.Recovery
	// cleanup   *background.Cleanup
}

func NewServer(ctx context.Context, cfg config.Config, logger *slog.Logger) (_ *Server, retErr error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}

	var cleanupstack cleanupStack
	defer func() {
		if retErr == nil {
			return
		}
		if err := cleanupstack.run(); err != nil {
			retErr = errors.Join(retErr, fmt.Errorf("cleanup failed server initialization: %w", err))
		}
	}()

	// Initialize DB, migrations, and repositories for configured backend.
	repositories, closeDB, err := factory.Open(ctx, cfg.Database, logger)
	if err != nil {
		return nil, fmt.Errorf("initialize repositories: %w", err)
	}
	cleanupstack.push("close database", closeDB)

	// Initialize s3 Storage
	storage, err := s3.InitializeStorage(ctx, s3.Config(cfg.Storage), logger)
	if err != nil {
		return nil, fmt.Errorf("initialize storage: %w", err)
	}

	// Staging file Storage
	stagingStorage, err := staging.NewFilesystem(cfg.Staging.Directory)
	if err != nil {
		return nil, fmt.Errorf("staging quota storage: %w", err)
	}
	cleanupstack.push("close staging storage", stagingStorage.Close)

	// Upload recovery for resolving inconsistency btw staging file and postgres offset of the files
	recovery := uploadrecovery.NewUploadRecovery(
		repositories.UploadSessions,
		stagingStorage,
	)

	recoveryResult, err := recovery.Recover(ctx)
	if err != nil {
		return nil, fmt.Errorf("recover upload staging: %w", err)
	}

	cleanup, err := cleanup.New(
		repositories.UploadSessions,
		stagingStorage,
		logger,
		cleanup.Config{
			Interval:     cfg.Background.CleanupInterval.Value(),
			StagingGrace: 30 * time.Minute,
			BatchSize:    30,
		},
	)

	if err != nil {
    return nil, fmt.Errorf("initialize staging cleanup worker: %w", err)
}

	reconciliationService, err := reconciliation.New(
		repositories.ContentObjects,
		storage,
		reconciliation.NewLoggerReporter(logger),
		reconciliation.Config{
			BatchSize:     30,
			VerifyContent: false,
			OrphanGrace:   30 * time.Minute,
		},
	)


	if err != nil {
		return nil, fmt.Errorf("create reconciliation service: %w", err)
	}

	reconciler, err := reconciliation.NewRunner(
		reconciliationService,
		logger,
		reconciliation.RunnerConfig{
			Interval: cfg.Background.RecoveryInterval.Value(),
		},
	)
	if err != nil {
		return nil, fmt.Errorf("create reconciliation runner: %w", err)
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
		return nil, fmt.Errorf("ingestion backpressure: %w", err)
	}

	// Staging Quota size
	stagingQuota, err := backpressure.NewStagingQuota(
		cfg.Ingestion.MaxStagingBytes,
		recoveryResult.TotalStagingBytes,
	)

	if err != nil {
		return nil, fmt.Errorf("staging quota storage: %w", err)
	}

	// Upload Commit Service (Staged to committed)
	committer, err := uploadcommit.NewUploadCommitService(
		ctx,
		repositories.Versions,
		repositories.UploadSessions,
		stagingStorage,
		storage,
		cfg.Ingestion.PromotionWorkers,
		cfg.Ingestion.PromotionQueueSize,
		uploadcommit.SchedulerConfig{
			BatchSize:     cfg.Ingestion.PromotionBatchSize,
			ScanInterval:  cfg.Ingestion.PromotionScanInterval.Value(),
			RetryInterval: cfg.Ingestion.PromotionRetryInterval.Value(),
			Logger:        logger,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("initialize upload commit service: %w", err)
	}
	cleanupstack.push("close upload commit service", func() error {
		committer.Close()
		return nil
	})

	// Upload Orchestration
	ingestionService, err := orchestration.NewIngestionOrchestrationService(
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
		cleanup:        cleanup,
		reconciler:     reconciler,
	}

	srv.listenFn = net.Listen

	cleanupstack.release()
	return srv, nil
}
