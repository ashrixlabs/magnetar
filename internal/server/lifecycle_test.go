package server

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"strings"
	"testing"
	"time"

	grpcTransport "github.com/ashrixlabs/magnetar/internal/transport/grpc"
)

func newTestServer(t *testing.T) *Server {
	t.Helper()

	logger := slog.New(
		slog.NewTextHandler(io.Discard, nil),
	)

	cfg := validTestConfig()
	cfg.GRPC.Address = "127.0.0.1:0"

	srv, err := NewServer(cfg, logger)

	if err != nil {
		t.Fatalf("NewServer failed: %v", err)
	}

	srv.initializeDBFn = func(ctx context.Context) error {
		return nil
	}

	srv.initializeStorageFn = func(ctx context.Context) error {
		return nil
	}

	srv.initializeTransportsFn = func() error {
		srv.grpcServer = grpcTransport.New(logger, nil)

		return nil
	}
	srv.listenFn = net.Listen

	return srv
}

func TestServerRunStopsOnContextCancellation(t *testing.T) {
	srv := newTestServer(t)

	ctx, cancel := context.WithCancel(context.Background())

	runDone := make(chan error, 1)

	go func() {
		runDone <- srv.Run(ctx)
	}()

	cancel()

	select {
	case err := <-runDone:
		if err != nil {
			t.Fatalf("Run returned unexpected error: %v", err)
		}

	case <-time.After(2 * time.Second):
		t.Fatal("Run did not stop after context cancellation")
	}
}

func TestServerRunCannotStartTwice(t *testing.T) {
	srv := newTestServer(t)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	if err := srv.Run(ctx); err != nil {
		t.Fatalf("first Run failed: %v", err)
	}

	err := srv.Run(context.Background())

	if err == nil {
		t.Fatal("expected second Run to fail")
	}

	if !strings.Contains(err.Error(), "already been started") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestServerShutdownIsIdempotent(t *testing.T) {
	srv := newTestServer(t)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if err := srv.Shutdown(ctx); err != nil {
		t.Fatalf("first Shutdown failed: %v", err)
	}

	if err := srv.Shutdown(ctx); err != nil {
		t.Fatalf("second Shutdown failed: %v", err)
	}
}

func TestServerCannotRunAfterShutdown(t *testing.T) {
	srv := newTestServer(t)

	if err := srv.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown failed: %v", err)
	}

	err := srv.Run(context.Background())

	if err == nil {
		t.Fatal("expected Run after Shutdown to fail")
	}

	if !strings.Contains(err.Error(), "shutting down") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestShutdownCancelsRunningServer(t *testing.T) {
	srv := newTestServer(t)

	runDone := make(chan error, 1)

	go func() {
		runDone <- srv.Run(context.Background())
	}()

	// Wait until Run has established its runtime context.
	deadline := time.After(2 * time.Second)

	for {
		srv.mu.Lock()
		started := srv.runStarted
		srv.mu.Unlock()

		if started {
			break
		}

		select {
		case <-deadline:
			t.Fatal("server did not start")
		default:
			time.Sleep(time.Millisecond)
		}
	}

	ctx, cancel := context.WithTimeout(
		context.Background(),
		2*time.Second,
	)
	defer cancel()

	if err := srv.Shutdown(ctx); err != nil {
		t.Fatalf("Shutdown failed: %v", err)
	}

	select {
	case err := <-runDone:
		if err != nil {
			t.Fatalf("Run returned unexpected error: %v", err)
		}

	case <-time.After(2 * time.Second):
		t.Fatal("Run did not stop after Shutdown")
	}
}

func TestShutdownCanBeWaitedOnAfterCallerTimesOut(t *testing.T) {
	srv := newTestServer(t)

	initEntered := make(chan struct{})
	releaseInit := make(chan struct{})

	srv.initializeDBFn = func(context.Context) error {
		close(initEntered)

		// Deliberately simulate an initializer that takes time
		// to finish even after its context is cancelled.
		<-releaseInit

		return errors.New("controlled initialization failure")
	}

	runDone := make(chan error, 1)

	go func() {
		runDone <- srv.Run(context.Background())
	}()

	select {
	case <-initEntered:
	case <-time.After(2 * time.Second):
		t.Fatal("database initialization did not start")
	}

	firstCtx, firstCancel := context.WithTimeout(
		context.Background(),
		20*time.Millisecond,
	)
	defer firstCancel()

	err := srv.Shutdown(firstCtx)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf(
			"first Shutdown error = %v, want context deadline exceeded",
			err,
		)
	}

	// Allow Run to finish initialization and close runDone.
	close(releaseInit)

	select {
	case err := <-runDone:
		if err == nil {
			t.Fatal("expected controlled initialization failure")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not finish after initialization was released")
	}

	secondCtx, secondCancel := context.WithTimeout(
		context.Background(),
		2*time.Second,
	)
	defer secondCancel()

	if err := srv.Shutdown(secondCtx); err != nil {
		t.Fatalf("second Shutdown failed: %v", err)
	}
}


func TestServerRunReturnsWhenGRPCServeFails(t *testing.T) {
    srv := newTestServer(t)

    listenerReady := make(chan net.Listener, 1)

    srv.listenFn = func(network, address string) (net.Listener, error) {
        listener, err := net.Listen(network, address)
        if err != nil {
            return nil, err
        }

        listenerReady <- listener
        return listener, nil
    }

    runDone := make(chan error, 1)

    go func() {
        runDone <- srv.Run(context.Background())
    }()

    var listener net.Listener

    select {
    case listener = <-listenerReady:
    case <-time.After(2 * time.Second):
        t.Fatal("gRPC listener was not created")
    }

    if err := listener.Close(); err != nil {
        t.Fatalf("failed to close listener: %v", err)
    }

    select {
    case err := <-runDone:
        if err == nil {
            t.Fatal("expected Run to return a gRPC serving error")
        }

        if !strings.Contains(err.Error(), "grpc server failed") {
            t.Fatalf("unexpected Run error: %v", err)
        }

    case <-time.After(2 * time.Second):
        t.Fatal("Run did not return after gRPC serving failure")
    }

    shutdownCtx, cancel := context.WithTimeout(
        context.Background(),
        2*time.Second,
    )
    defer cancel()

    if err := srv.Shutdown(shutdownCtx); err != nil {
        t.Fatalf("Shutdown failed: %v", err)
    }
}
