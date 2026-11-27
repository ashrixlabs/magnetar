package server

import (
	"context"
	"log/slog"
	"sync"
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

	// Future infrastructure dependencies:
	//
	// db      *sql.DB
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

	return &Server{
		config:       cfg,
		logger:       logger,
		runDone:      make(chan struct{}),
		shutdownDone: make(chan struct{}),
	}, nil
}
