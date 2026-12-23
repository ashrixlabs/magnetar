package edge

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/ashrixlabs/magnetar/internal/edge/config"
)

type fakeComponent struct {
	runFunc func(context.Context) error

	started chan struct{}
	stopped chan struct{}

	startOnce sync.Once
	stopOnce  sync.Once
}

func newFakeComponent(runFunc func(context.Context) error) *fakeComponent {
	return &fakeComponent{
		runFunc: runFunc,
		started: make(chan struct{}),
		stopped: make(chan struct{}),
	}
}

func (f *fakeComponent) Run(ctx context.Context) error {
	f.startOnce.Do(func() {
		close(f.started)
	})

	defer f.stopOnce.Do(func() {
		close(f.stopped)
	})

	return f.runFunc(ctx)
}

func newTestAgent(t *testing.T, components Components) *Agent {
	t.Helper()

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	cfg := &config.Config{}

	return &Agent{
		config:     cfg,
		components: components,
		logger:     logger,
	}
}

func waitFor(t *testing.T, ch <-chan struct{}) {
	t.Helper()

	select {
	case <-ch:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for component")
	}
}

// --------------------------------------------------
// Startup
// --------------------------------------------------

func TestAgentRun_StartsConfiguredComponents(t *testing.T) {
	heartbeat := newFakeComponent(func(ctx context.Context) error {
		<-ctx.Done()
		return ctx.Err()
	})

	scanner := newFakeComponent(func(ctx context.Context) error {
		<-ctx.Done()
		return ctx.Err()
	})

	uploader := newFakeComponent(func(ctx context.Context) error {
		<-ctx.Done()
		return ctx.Err()
	})

	agent := newTestAgent(t, Components{
		Heartbeat: heartbeat,
		Scanner:   scanner,
		Uploader:  uploader,
	})

	ctx, cancel := context.WithCancel(context.Background())

	done := make(chan error, 1)

	go func() {
		done <- agent.Run(ctx)
	}()

	waitFor(t, heartbeat.started)
	waitFor(t, scanner.started)
	waitFor(t, uploader.started)

	cancel()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run() returned unexpected error: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("agent did not stop after cancellation")
	}

	waitFor(t, heartbeat.stopped)
	waitFor(t, scanner.stopped)
	waitFor(t, uploader.stopped)
}

// --------------------------------------------------
// Graceful shutdown
// --------------------------------------------------

func TestAgentRun_CancelsComponentsOnParentCancellation(t *testing.T) {
	var mu sync.Mutex
	cancelled := 0

	component := func() *fakeComponent {
		return newFakeComponent(func(ctx context.Context) error {
			<-ctx.Done()

			mu.Lock()
			cancelled++
			mu.Unlock()

			return ctx.Err()
		})
	}

	heartbeat := component()
	scanner := component()
	uploader := component()

	agent := newTestAgent(t, Components{
		Heartbeat: heartbeat,
		Scanner:   scanner,
		Uploader:  uploader,
	})

	ctx, cancel := context.WithCancel(context.Background())

	done := make(chan error, 1)

	go func() {
		done <- agent.Run(ctx)
	}()

	waitFor(t, heartbeat.started)
	waitFor(t, scanner.started)
	waitFor(t, uploader.started)

	cancel()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run() returned unexpected error: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("agent failed to shut down")
	}

	mu.Lock()
	defer mu.Unlock()

	if cancelled != 3 {
		t.Fatalf("cancelled components = %d, want 3", cancelled)
	}
}

// --------------------------------------------------
// Component failure
// --------------------------------------------------

func TestAgentRun_ComponentFailureCancelsOthers(t *testing.T) {
	expectedErr := errors.New("heartbeat connection failed")

	heartbeat := newFakeComponent(func(ctx context.Context) error {
		return expectedErr
	})

	scanner := newFakeComponent(func(ctx context.Context) error {
		<-ctx.Done()
		return ctx.Err()
	})

	uploader := newFakeComponent(func(ctx context.Context) error {
		<-ctx.Done()
		return ctx.Err()
	})

	agent := newTestAgent(t, Components{
		Heartbeat: heartbeat,
		Scanner:   scanner,
		Uploader:  uploader,
	})

	err := agent.Run(context.Background())

	if err == nil {
		t.Fatal("expected component failure")
	}

	if !errors.Is(err, expectedErr) {
		t.Fatalf("error = %v, want wrapped error %v", err, expectedErr)
	}

	waitFor(t, scanner.stopped)
	waitFor(t, uploader.stopped)
}

// --------------------------------------------------
// Unexpected clean termination
// --------------------------------------------------

func TestAgentRun_UnexpectedComponentExit(t *testing.T) {
	heartbeat := newFakeComponent(func(ctx context.Context) error {
		return nil
	})

	scanner := newFakeComponent(func(ctx context.Context) error {
		<-ctx.Done()
		return ctx.Err()
	})

	agent := newTestAgent(t, Components{
		Heartbeat: heartbeat,
		Scanner:   scanner,
	})

	err := agent.Run(context.Background())

	if err == nil {
		t.Fatal("expected unexpected component termination error")
	}

	waitFor(t, scanner.stopped)
}

// --------------------------------------------------
// No components
// --------------------------------------------------

func TestAgentRun_NoComponentsConfigured(t *testing.T) {
	agent := newTestAgent(t, Components{})

	err := agent.Run(context.Background())

	if err == nil {
		t.Fatal("expected error when no components are configured")
	}
}

// --------------------------------------------------
// Invalid context
// --------------------------------------------------

func TestAgentRun_NilContext(t *testing.T) {
	agent := newTestAgent(t, Components{})

	err := agent.Run(context.TODO())

	if err == nil {
		t.Fatal("expected error for nil context")
	}
}


func TestAgentRun_WaitsForComponentsToStop(t *testing.T) {
	cleanupStarted := make(chan struct{})
	allowCleanup := make(chan struct{})
	// componentStopped := make(chan struct{})

	component := newFakeComponent(func(ctx context.Context) error {
		<-ctx.Done()

		close(cleanupStarted)

		// Simulate a component performing shutdown cleanup.
		<-allowCleanup

		return ctx.Err()
	})

	agent := newTestAgent(t, Components{
		Heartbeat: component,
	})

	ctx, cancel := context.WithCancel(context.Background())

	runDone := make(chan error, 1)

	go func() {
		runDone <- agent.Run(ctx)
	}()

	waitFor(t, component.started)

	cancel()

	waitFor(t, cleanupStarted)

	// Run must not return while cleanup is still blocked.
	select {
	case err := <-runDone:
		t.Fatalf("Run returned before component cleanup finished: %v", err)
	case <-time.After(100 * time.Millisecond):
		// Expected: Run is still waiting.
	}

	close(allowCleanup)

	select {
	case err := <-runDone:
		if err != nil {
			t.Fatalf("Run returned unexpected error: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not return after component cleanup finished")
	}

	select {
	case <-component.stopped:
		// Expected.
	default:
		t.Fatal("component has not stopped")
	}
}