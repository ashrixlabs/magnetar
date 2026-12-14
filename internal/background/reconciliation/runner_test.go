package reconciliation

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"
)

func TestRunnerStartsInitialReconciliationAndStopsOnCancellation(t *testing.T) {
	repo := newMemoryContentRepository()
	repo.listCalled = make(chan struct{}, 1)
	objects := newMemoryObjectStore()
	objects.listCalled = make(chan struct{}, 1)
	reporter := &recordingReporter{}
	service, err := New(repo, objects, reporter, Config{BatchSize: 2})
	if err != nil {
		t.Fatalf("create reconciliation service: %v", err)
	}
	runner, err := NewRunner(
		service,
		slog.New(slog.NewTextHandler(io.Discard, nil)),
		RunnerConfig{Interval: time.Hour},
	)
	if err != nil {
		t.Fatalf("create reconciliation runner: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- runner.Run(ctx)
	}()

	select {
	case <-objects.listCalled:
	case <-time.After(time.Second):
		cancel()
		t.Fatal("runner did not perform its initial reconciliation pass")
	}
	cancel()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("runner returned error after cancellation: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("runner did not stop promptly after cancellation")
	}
}

func TestRunnerAlreadyCanceledReturnsPromptly(t *testing.T) {
	service, err := New(
		newMemoryContentRepository(),
		newMemoryObjectStore(),
		&recordingReporter{},
		Config{BatchSize: 2},
	)
	if err != nil {
		t.Fatalf("create reconciliation service: %v", err)
	}
	runner, err := NewRunner(service, nil, RunnerConfig{Interval: time.Hour})
	if err != nil {
		t.Fatalf("create reconciliation runner: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	done := make(chan error, 1)
	go func() {
		done <- runner.Run(ctx)
	}()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("runner returned error for canceled context: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("runner did not return promptly for canceled context")
	}
}
