package server

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"sync"
	"time"

	"github.com/ashrixlabs/magnetar/internal/agent"
	"github.com/ashrixlabs/magnetar/internal/background/cleanup"
	"github.com/ashrixlabs/magnetar/internal/background/reconciliation"
	"github.com/ashrixlabs/magnetar/internal/config"
	"github.com/ashrixlabs/magnetar/internal/metrics"

	"github.com/ashrixlabs/magnetar/internal/ingestion/adminservice"
	"github.com/ashrixlabs/magnetar/internal/ingestion/backpressure"
	"github.com/ashrixlabs/magnetar/internal/ingestion/orchestration"
	"github.com/ashrixlabs/magnetar/internal/ingestion/uploadcommit"
	"github.com/ashrixlabs/magnetar/internal/ingestion/uploadrecovery"
	"github.com/ashrixlabs/magnetar/internal/repository/factory"
	"github.com/ashrixlabs/magnetar/internal/storage/s3"
	"github.com/ashrixlabs/magnetar/internal/storage/staging"
	grpcTransport "github.com/ashrixlabs/magnetar/internal/transport/grpc"
	httpTransport "github.com/ashrixlabs/magnetar/internal/transport/http"
	"github.com/ashrixlabs/magnetar/internal/transport/http/auth"
)

// Options are optional knobs, mainly for tests.
type Options struct {
	// Listener, when set, is used instead of listening on config.GRPC.Address.
	// Tests pass a listener bound to 127.0.0.1:0 and read its address.
	Listener net.Listener

	Tuning Tuning

	AdminPassHash string

	DisableReconciliation bool
}

type Server struct {
	config config.Config
	logger *slog.Logger

	mu sync.Mutex

	runStarted      bool
	shutdownStarted bool

	runCancel context.CancelFunc
	runDone   chan struct{}
	readyOnce sync.Once
	ready     chan struct{}

	shutdownDone chan struct{}
	shutdownErr  error

	closeDB        func() error
	repositories   *factory.Repositories
	storage        s3.ObjectStore
	stagingStorage staging.Storage

	grpcServer *grpcTransport.Server
	httpServer *httpTransport.Server
	ingestion  *orchestration.IngestionOrchestrationService
	committer  *uploadcommit.UploadCommitService
	listenFn   func(network, address string) (net.Listener, error)

	cleanup    *cleanup.Worker
	reconciler *reconciliation.Runner
}

// NewServer opens the configured database, object storage and staging
// directory, then assembles the server. It is the production entry point.
func NewServer(ctx context.Context, cfg config.Config, logger *slog.Logger) (*Server, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}

	// Load Admin Auth Credentials from environment
	hash, err := auth.ResolveAdminHash(os.Getenv, logger)
	if err != nil {
		return nil, fmt.Errorf("auth credentials: %w", err)
	}
	os.Unsetenv("MAGNETAR_ADMIN_PASSWORD")

	deps, err := OpenDependencies(ctx, cfg, logger)
	if err != nil {
		return nil, err
	}

	srv, err := NewServerWithDependencies(ctx, cfg, logger, deps, Options{AdminPassHash: hash})
	if err != nil {
		if cerr := deps.close(); cerr != nil {
			err = errors.Join(err, fmt.Errorf("cleanup failed server initialization: %w", cerr))
		}
		return nil, err
	}
	return srv, nil
}

func NewServerWithDependencies(
	ctx context.Context,
	cfg config.Config,
	logger *slog.Logger,
	deps Dependencies,
	opts Options,
) (_ *Server, retErr error) {
	if ctx == nil {
		return nil, errors.New("server context is nil")
	}
	if logger == nil {
		logger = slog.Default()
	}
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if err := deps.Validate(); err != nil {
		return nil, err
	}
	tuning := opts.Tuning.withDefaults()
	repositories := deps.Repositories

	// Only workers started inside this function need unwinding on failure.
	var cleanupstack cleanupStack
	defer func() {
		if retErr == nil {
			return
		}
		if err := cleanupstack.run(); err != nil {
			retErr = errors.Join(retErr, fmt.Errorf("cleanup failed server initialization: %w", err))
		}
	}()

	// Upload recovery for resolving inconsistency btw staging file and db offset of the files
	recovery := uploadrecovery.NewUploadRecovery(repositories.UploadSessions, deps.Staging)
	recoveryResult, err := recovery.Recover(ctx)
	if err != nil {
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

	// Metrics For Prometheus
	prometheusMetrics := metrics.New()

	var reconciler *reconciliation.Runner
	if !opts.DisableReconciliation {
		reconciliationService, err := reconciliation.New(
			repositories.ContentObjects,
			deps.ObjectStore,
			reconciliation.NewLoggerReporter(logger),
			reconciliation.Config{
				BatchSize:     tuning.ReconcileBatchSize,
				VerifyContent: tuning.ReconcileVerifyContent,
				OrphanGrace:   tuning.ReconcileOrphanGrace,
			},
		)
		if err != nil {
			return nil, fmt.Errorf("create reconciliation service: %w", err)
		}
		reconciler, err = reconciliation.NewRunner(
			reconciliationService,
			logger,
			reconciliation.RunnerConfig{
				Interval: cfg.Background.RecoveryInterval.Value(),
				Observer: prometheusMetrics.ReconciliationObserver(),
			},
		)
		if err != nil {
			return nil, fmt.Errorf("create reconciliation runner: %w", err)
		}
	}

	//===================================================================
	// INGESTION ORCHESTRATION
	// ===================================================================

	// BackPressure Config For Ingestion
	ingestionBackpressure, err := backpressure.NewUploadAdmission(
		backpressure.UploadAdmissionConfig{
			MaxConcurrentUploads: cfg.Ingestion.MaxConcurrentUploads,
			MaxConcurrentPerEdge: cfg.Ingestion.MaxConcurrentPerEdge,
			MaxConcurrentStaging: cfg.Ingestion.MaxConcurrentStaging,
			OperationTimeout:     cfg.Ingestion.OperationTimeout.Value(),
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

	cleanupWorker, err := cleanup.New(
		repositories.UploadSessions,
		deps.Staging,
		logger,
		cleanup.Config{
			Interval:     cfg.Background.CleanupInterval.Value(),
			StagingGrace: tuning.CleanupStagingGrace,
			BatchSize:    tuning.CleanupBatchSize,
			Observer:     prometheusMetrics.CleanupObserver(),
			OnRemoved: func(n int64) {
				if err := stagingQuota.Release(n); err != nil {
					logger.Warn("release staging quota", "bytes", n, "error", err)
				}
			},
		},
		stagingQuota.Release,
	)

	if err != nil {
		return nil, fmt.Errorf("initialize staging cleanup worker: %w", err)
	}

	// Upload Commit Service (Staged to committed)
	committer, err := uploadcommit.NewUploadCommitService(
		ctx,
		repositories.Versions,
		repositories.UploadSessions,
		deps.Staging,
		deps.ObjectStore,
		cfg.Ingestion.PromotionWorkers,
		cfg.Ingestion.PromotionQueueSize,
		uploadcommit.SchedulerConfig{
			BatchSize:     cfg.Ingestion.PromotionBatchSize,
			ScanInterval:  cfg.Ingestion.PromotionScanInterval.Value(),
			RetryInterval: cfg.Ingestion.PromotionRetryInterval.Value(),
			Logger:        logger,
			Observer:      prometheusMetrics.CommitObserver(),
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
		deps.Staging,
		stagingQuota,
		cfg.Ingestion.MaxChunkBytes,
		cfg.Ingestion.MaxConcurrentFinalizations,
		cfg.Ingestion.FinalizationQueueSize,
		committer,
	)

	if err != nil {
		return nil, fmt.Errorf("initialize ingestion orchestration service: %w", err)
	}

	// Initialize Agentsvc(Agent, config) Service
	agentService := agent.NewAgentService(
		repositories.Agents,
		repositories.AgentConfigs,
		time.Duration(cfg.Edge.CredentialTTL),
	)
	// source service init
	sourceService := agent.NewSourceService(repositories.Sources, repositories.Agents, repositories.AgentConfigs)

	// GRPC Transport
	grpcServer := grpcTransport.New(
		logger,
		agentService,
		grpcTransport.NewManagementHandler(agentService),
		grpcTransport.NewIngestionHandler(ingestionService, prometheusMetrics),
	)

	adminIngestion := adminservice.NewAdminService(
		repositories.Versions,
		repositories.UploadSessions,
		repositories.ContentObjects,
		deps.ObjectStore,
	)
	storagePing := func(pingCtx context.Context) error {
		_, _, err := deps.ObjectStore.List(pingCtx, "", 1)
		return err
	}

	httpServer, err := httpTransport.New(ctx, logger, httpTransport.Dependencies{
		AgentService:   agentService,
		SourceService:  sourceService,
		AdminIngestion: adminIngestion,
		DBPing:         repositories.Ping,
		StoragePing:    storagePing,
		Metrics:        prometheusMetrics,
		AdminHash:      opts.AdminPassHash,
	})
	if err != nil {
		return nil, fmt.Errorf("initialize http server: %w", err)
	}

	srv := &Server{
		config:         cfg,
		logger:         logger,
		closeDB:        deps.CloseDB,
		storage:        deps.ObjectStore,
		stagingStorage: deps.Staging,
		repositories:   repositories,
		grpcServer:     grpcServer,
		httpServer:     httpServer,
		ingestion:      ingestionService,
		committer:      committer,
		runDone:        make(chan struct{}),
		ready:          make(chan struct{}),
		shutdownDone:   make(chan struct{}),
		cleanup:        cleanupWorker,
		reconciler:     reconciler,
		listenFn:       net.Listen,
	}

	if opts.Listener != nil {
		listener := opts.Listener
		srv.listenFn = func(string, string) (net.Listener, error) { return listener, nil }
	}

	cleanupstack.release()
	return srv, nil
}
