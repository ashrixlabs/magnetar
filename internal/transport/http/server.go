package http

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"time"

	"github.com/ashrixlabs/magnetar/internal/agent"
	// "github.com/ashrixlabs/magnetar/internal/background/reconciliation"
	"github.com/ashrixlabs/magnetar/internal/ingestion/adminservice"
	"github.com/ashrixlabs/magnetar/internal/metrics"
	"github.com/ashrixlabs/magnetar/internal/transport/http/handlers"
)

type Dependencies struct {
	AgentService   *agent.AgentService
	SourceService  *agent.SourceService
	AdminIngestion *adminservice.AdminService
	DBPing         func(context.Context) error
	StoragePing    func(context.Context) error
	Metrics        *metrics.Metrics
	AdminHash      string
}

type Server struct {
	logger     *slog.Logger
	httpServer *http.Server
	handler    http.Handler
}

func New(ctx context.Context, logger *slog.Logger, deps Dependencies) (*Server, error) {
	if logger == nil {
		logger = slog.Default()
	}
	if deps.AgentService == nil {
		return nil, errors.New("http server: agent service is required")
	}
	if deps.SourceService == nil {
		return nil, errors.New("http server: source service is required")
	}

	if deps.AdminIngestion == nil {
		return nil, errors.New("http server: admin ingestion service is required")
	}
	if deps.AdminHash == "" {
		return nil, errors.New("http server: admin hash is required")
	}

	// handlers
	authH, err := handlers.NewAuthHandler(handlers.AuthConfig{Hash: deps.AdminHash, SecureCookies: false}, logger)
	if err != nil {
		return nil, err
	}
	health := handlers.NewHealthHandler(deps.DBPing, deps.StoragePing)
	sources := handlers.NewSourceHandler(deps.SourceService)
	agents := handlers.NewAgentHandler(deps.AgentService, deps.SourceService, time.Now)
	versions := handlers.NewVersionHandler(deps.AdminIngestion)
	uploads := handlers.NewUploadHandler(deps.AdminIngestion)

	router := NewRouter(authH.Require)

	// Public operational & authentication endpoints.
	router.HandlePublic("POST /auth/login", http.HandlerFunc(authH.Login))
	router.HandlePublic("GET /healthz", http.HandlerFunc(health.Healthz))
	router.HandlePublic("GET /readyz", http.HandlerFunc(health.Readyz))
	if deps.Metrics != nil {
		router.HandlePublic("GET /metrics", deps.Metrics.Handler())
	}

	// Auth
	router.HandleFunc("POST /api/logout", authH.Logout)
	router.HandleFunc("GET /api/session", authH.Me)

	// Sources
	router.HandleFunc("POST /api/sources", sources.Create)
	router.HandleFunc("GET /api/sources", sources.List)
	router.HandleFunc("GET /api/sources/{source_id}", sources.Get)
	router.HandleFunc("PATCH /api/sources/{source_id}", sources.Update)
	router.HandleFunc("DELETE /api/sources/{source_id}", sources.Delete)

	// Agents & Credentials
	router.HandleFunc("GET /api/agents", agents.List)
	router.HandleFunc("GET /api/agents/{agent_id}", agents.Get)
	router.HandleFunc("GET /api/agents/{agent_id}/config", agents.GetConfig)
	router.HandleFunc("GET /api/agents/{agent_id}/config/revisions", agents.ListConfigRevisions)
	router.HandleFunc("POST /api/agents/{agent_id}/credentials/rotate", agents.RotateCredential)

	// Ingested Versions
	router.HandleFunc("GET /api/versions", versions.List)
	router.HandleFunc("GET /api/versions/{version_id}", versions.Get)
	router.HandleFunc("GET /api/versions/{version_id}/content", versions.GetContent)
	router.HandleFunc("GET /api/versions/{version_id}/url", versions.GetSignedUrl)

	// Upload Sessions
	router.HandleFunc("GET /api/uploads", uploads.List)
	router.HandleFunc("GET /api/uploads/{upload_id}", uploads.Get)

	handler := Chain(router.Handler(),
		RequestID,
		Observe(logger, deps.Metrics),
		Recovery(logger),
	)

	// To prune expired sessions and idle limiter entries until ctx ends
	go authH.Run(ctx)

	return &Server{
		logger:  logger,
		handler: handler,
		httpServer: &http.Server{
			Handler:           handler,
			ReadHeaderTimeout: 10 * time.Second,
			IdleTimeout:       60 * time.Second,
		},
	}, nil
}

func (s *Server) Serve(listener net.Listener) error {
	if listener == nil {
		return errors.New("http listener is nil")
	}
	s.logger.Info("http server listening", "address", listener.Addr().String())
	err := s.httpServer.Serve(listener)
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

func (s *Server) Shutdown(ctx context.Context) error {
	return s.httpServer.Shutdown(ctx)
}
