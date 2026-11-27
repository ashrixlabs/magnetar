package server

import (
	"context"
	"fmt"
)

// Run starts the server and blocks until its context is cancelled.
func (s *Server) Run(parent context.Context) error {
	if parent == nil {
		return fmt.Errorf("run context cannot be nil")
	}

	s.mu.Lock()

	if s.runStarted {
		s.mu.Unlock()
		return fmt.Errorf("server has already been started")
	}

	if s.shutdownStarted {
		s.mu.Unlock()
		return fmt.Errorf("server is already shutting down")
	}

	runCtx, cancel := context.WithCancel(parent)

	s.runStarted = true
	s.runCancel = cancel

	s.mu.Unlock()

	defer close(s.runDone)
	defer cancel()

	if err := s.initializeDBFn(runCtx); err != nil {
		return fmt.Errorf("initialize server dependencies: %w", err)
	}

	if err := s.initializeStorageFn(runCtx); err != nil {
		return fmt.Errorf("initialize server dependencies: %w", err)
	}

	

	s.logger.Info("starting Magnetar server",
		"grpc_address", s.config.GRPC.Address,
		"http_enabled", s.config.HTTP.Enabled,
	)

	// TODO(M1): Start runtime components here as they are implemented.
	//
	// Future startup sequence:
	//
	// 1. Start promotion workers.
	// 2. Start recovery and cleanup loops.
	// 3. Start the gRPC listener.
	// 4. Start the optional HTTP listener.
	//
	// Each component must report startup/runtime failures to the
	// server lifecycle rather than silently terminating.

	<-runCtx.Done()

	s.logger.Info("Magnetar server runtime stopped",
		"reason", runCtx.Err(),
	)

	return nil
}

// Shutdown gracefully stops the server.
//
// It is safe to call Shutdown multiple times.
func (s *Server) Shutdown(ctx context.Context) error {
	if ctx == nil {
		return fmt.Errorf("shutdown context cannot be nil")
	}

	s.mu.Lock()

	s.shutdownStarted = true
	cancel := s.runCancel
	wasStarted := s.runStarted

	s.mu.Unlock()

	s.shutdownOnce.Do(func() {
		s.logger.Info("shutting down Magnetar server")

		// Stop the runtime context so background work can begin
		// responding to cancellation.
		if cancel != nil {
			cancel()
		}

		// Wait for Run to finish coordinating runtime components.
		if wasStarted {
			select {
			case <-s.runDone:
			case <-ctx.Done():
				s.shutdownErr = ctx.Err()
				// close(s.shutdownDone)
				return
			}
		}

		if s.db != nil {
			s.db.Close()
		}
		s.logger.Info("Postgres connection pool closed")

		// TODO(M1): Close initialized resources here.
		//
		// Future shutdown sequence:
		//
		// 1. Stop accepting new gRPC and HTTP requests.
		// 2. Stop background schedulers and recovery loops.
		// 3. Drain active requests and operations.
		// 4. Stop promotion workers.
		// 5. Close S3/storage clients if they require explicit cleanup.
		// 6. Close the PostgreSQL connection pool.

		s.logger.Info("Magnetar server shutdown complete")

		close(s.shutdownDone)
	})

	select {
	case <-s.shutdownDone:
		return s.shutdownErr
	case <-ctx.Done():
		return ctx.Err()
	}
}
