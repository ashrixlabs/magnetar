package server

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"
)

// Ready returns a channel that is closed once Run has started its listeners
// and background workers. Callers waiting on Ready should also select on Run
// returning early.
func (s *Server) Ready() <-chan struct{} {
	return s.ready
}

func (s *Server) markReady() {
	if s.ready != nil {
		s.readyOnce.Do(func() {
			close(s.ready)
		})
	}
}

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

	var workers sync.WaitGroup
	workerErr := make(chan error, 3)

	defer func() {
		cancel()
		workers.Wait()
	}()

	s.logger.Info("starting Magnetar server",
		"grpc_address", s.config.GRPC.Address,
		"http_enabled", s.config.HTTP.Enabled,
	)

	listener, err := s.listenFn("tcp", s.config.GRPC.Address)
	if err != nil {
		return fmt.Errorf("listen grpc: %w", err)
	}

	startWorker := func(name string, run func(context.Context) error) {
		workers.Add(1)

		go func() {
			defer workers.Done()

			err := run(runCtx)
			if runCtx.Err() != nil {
				return
			}

			if err != nil {
				workerErr <- fmt.Errorf("%s: %w", name, err)
				return
			}

			workerErr <- fmt.Errorf(
				"%s stopped unexpectedly",
				name,
			)
		}()
	}

	// 1. Start the staged-upload promotion scheduler.
	if s.committer != nil {
		startWorker(
			"upload commit scheduler",
			s.committer.Run,
		)
	}

	// 2. Start staging cleanup.
	if s.cleanup != nil {
		startWorker(
			"staging cleanup",
			s.cleanup.Run,
		)
	}

	// 3. Start S3/database reconciliation.
	if s.reconciler != nil {
		startWorker(
			"storage reconciliation",
			s.reconciler.Run,
		)
	}

	serveErr := make(chan error, 1)

	go func() {
		serveErr <- s.grpcServer.Serve(listener)
	}()

	// // 4. Start the optional HTTP listener.
	// httpServeErr := make(chan error, 1)
	// if s.httpServer != nil {
	// 	httpListener, err := s.listenFn("tcp", s.config.HTTP.Address)
	// 	if err != nil {
	// 		return fmt.Errorf("listen http: %w", err)
	// 	}
	// 	go func() {
	// 		httpServeErr <- s.httpServer.Serve(httpListener)
	// 	}()
	// }

	s.markReady()

	select {
	case <-runCtx.Done():
		return nil
	case err := <-serveErr:
		if runCtx.Err() != nil {
			return nil
		}

		if err != nil {
			return fmt.Errorf("grpc server failed: %w", err)
		}

		return fmt.Errorf("grpc server stopped unexpectedly")
	// case err := <-httpServeErr:
	// 	if runCtx.Err() != nil {
	// 		return nil
	// 	}
	// 	if err != nil {
	// 		return fmt.Errorf("http server failed: %w", err)
	// 	}
	// 	return fmt.Errorf("http server stopped unexpectedly")
	case err := <-workerErr:
		if runCtx.Err() != nil {
			return nil
		}
		return err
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

	// if s.httpServer != nil {
	// 	if err := s.httpServer.Shutdown(shutdownCtx); err != nil {
	// 		shutdownErr = errors.Join(
	// 			shutdownErr,
	// 			fmt.Errorf("stop http server: %w", err),
	// 		)
	// 	}
	// }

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
