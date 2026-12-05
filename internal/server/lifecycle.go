package server

import (
	"context"
	"errors"
	"fmt"
	"time"
)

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
	var schedulerDone chan error
	defer func() {
		cancel()
		if schedulerDone != nil {
			<-schedulerDone
		}
	}()

	s.logger.Info("starting Magnetar server",
		"grpc_address", s.config.GRPC.Address,
		"http_enabled", s.config.HTTP.Enabled,
	)

	// 1. Start the staged-upload promotion scheduler.
	// 2. Start recovery and cleanup loops.
	// 3. Start the gRPC listener.

	listener, err := s.listenFn("tcp", s.config.GRPC.Address)
	if err != nil {
		return fmt.Errorf("listen grpc: %w", err)
	}

	schedulerDone = make(chan error, 1)
	go func() {
		defer close(schedulerDone)
		schedulerDone <- s.committer.Run(runCtx)
	}()

	serveErr := make(chan error, 1)

	go func() {
		serveErr <- s.grpcServer.Serve(listener)
	}()

	// 4. Start the optional HTTP listener.

	select {
	case <-runCtx.Done():
		return nil
	case err := <-serveErr:
		if err != nil {
			return fmt.Errorf("grpc server failed: %w", err)
		}
		return fmt.Errorf("grpc server stopped unexpectedly")
	case err := <-schedulerDone:
		if runCtx.Err() != nil {
			return nil
		}
		if err != nil {
			return fmt.Errorf("upload commit scheduler failed: %w", err)
		}
		return fmt.Errorf("upload commit scheduler stopped unexpectedly")
	}
}

func (s *Server) Shutdown(ctx context.Context) error {
	if ctx == nil {
		return fmt.Errorf("shutdown context cannot be nil")
	}

	s.mu.Lock()

	if !s.shutdownStarted {
		s.shutdownStarted = true

		cancel := s.runCancel
		wasStarted := s.runStarted

		go s.shutdown(cancel, wasStarted)
	}

	s.mu.Unlock()

	select {
	case <-s.shutdownDone:
		return s.shutdownErr

	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *Server) shutdown(cancel context.CancelFunc, wasStarted bool) {
	defer close(s.shutdownDone)

	s.logger.Info("shutting down Magnetar server")

	if cancel != nil {
		cancel()
	}

	if wasStarted {
		<-s.runDone
	}

	shutdownCtx, shutdownCancel := context.WithTimeout(
		context.Background(),
		30*time.Second,
	)
	defer shutdownCancel()

	var shutdownErr error

	if s.grpcServer != nil {
		if err := s.grpcServer.GracefulStop(shutdownCtx); err != nil {
			shutdownErr = errors.Join(
				shutdownErr,
				fmt.Errorf("stop grpc server: %w", err),
			)
		}
	}

	if s.ingestion != nil {
		s.ingestion.Close()
	}

	if s.committer != nil {
		s.committer.Close()
	}

	if s.stagingStorage != nil {
		if err := s.stagingStorage.Close(); err != nil {
			shutdownErr = errors.Join(shutdownErr, fmt.Errorf("close staging storage: %w", err))
		}
	}

	if s.closeDB != nil {
		if err := s.closeDB(); err != nil {
			shutdownErr = errors.Join(
				shutdownErr,
				fmt.Errorf("close database: %w", err),
			)
		} else {
			s.logger.Info("database connection closed")
		}
	}

	s.logger.Info("Magnetar server shutdown complete")

	s.shutdownErr = shutdownErr
}
