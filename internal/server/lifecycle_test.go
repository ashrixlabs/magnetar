package server

import (
	"context"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"
)

func newTestServer(t *testing.T) *Server {
	t.Helper()

	logger := slog.New(
		slog.NewTextHandler(io.Discard, nil),
	)

	srv, err := NewServer(validTestConfig(), logger)

	if err != nil {
		t.Fatalf("NewServer failed: %v", err)
	}

	srv.initializeDBFn = func(ctx context.Context) error {
		return nil
	}

	srv.initializeStorageFn = func(ctx context.Context) error {
		return nil
	}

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
