package heartbeat

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/ashrixlabs/magnetar/internal/edge/state"
	"github.com/ashrixlabs/magnetar/internal/edge/transport"
)

type fakeManagementClient struct {
	mu sync.Mutex

	heartbeatReply transport.HeartbeatReply
	heartbeatErr   error
	heartbeatCalls int
	heartbeatRev   int64

	configReply state.AgentConfiguration
	configErr   error
	configCalls int
	configRev   int64
}

func (f *fakeManagementClient) Heartbeat(
	_ context.Context,
	revision int64,
) (transport.HeartbeatReply, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.heartbeatCalls++
	f.heartbeatRev = revision

	return f.heartbeatReply, f.heartbeatErr
}

func (f *fakeManagementClient) GetConfiguration(
	_ context.Context,
	revision int64,
) (state.AgentConfiguration, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.configCalls++
	f.configRev = revision

	return f.configReply, f.configErr
}

type fakeRuntimeConfiguration struct {
	mu sync.Mutex

	current     state.AgentConfiguration
	currentErr  error
	updateErr   error
	updateCalls int
	updated     state.AgentConfiguration
}

func (f *fakeRuntimeConfiguration) Current(
	_ context.Context,
) (state.AgentConfiguration, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	if f.currentErr != nil {
		return state.AgentConfiguration{}, f.currentErr
	}

	return f.current, nil
}

func (f *fakeRuntimeConfiguration) Update(
	_ context.Context,
	cfg state.AgentConfiguration,
) error {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.updateCalls++
	f.updated = cfg

	if f.updateErr != nil {
		return f.updateErr
	}

	f.current = cfg
	return nil
}

func newTestHeartbeat(
	t *testing.T,
	client *fakeManagementClient,
	runtime *fakeRuntimeConfiguration,
) *Heartbeat {
	t.Helper()

	h, err := New(
		client,
		runtime,
		Config{
			Interval:       time.Minute,
			RPCTimeout:     time.Second,
			InitialBackoff: time.Second,
			MaxBackoff:     time.Minute,
		},
		slog.New(slog.NewTextHandler(io.Discard, nil)),
	)
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}

	return h
}

func TestNew(t *testing.T) {
	client := &fakeManagementClient{}
	runtime := &fakeRuntimeConfiguration{}

	validConfig := Config{
		Interval:       time.Minute,
		RPCTimeout:     time.Second,
		InitialBackoff: time.Second,
		MaxBackoff:     time.Minute,
	}

	tests := []struct {
		name    string
		client  ManagementClient
		runtime RuntimeConfiguration
		cfg     Config
		wantErr bool
	}{
		{
			name:    "valid configuration",
			client:  client,
			runtime: runtime,
			cfg:     validConfig,
		},
		{
			name:    "nil client",
			runtime: runtime,
			cfg:     validConfig,
			wantErr: true,
		},
		{
			name:    "nil runtime",
			client:  client,
			cfg:     validConfig,
			wantErr: true,
		},
		{
			name:    "zero interval",
			client:  client,
			runtime: runtime,
			cfg: Config{
				RPCTimeout:     time.Second,
				InitialBackoff: time.Second,
				MaxBackoff:     time.Minute,
			},
			wantErr: true,
		},
		{
			name:    "zero RPC timeout",
			client:  client,
			runtime: runtime,
			cfg: Config{
				Interval:       time.Minute,
				InitialBackoff: time.Second,
				MaxBackoff:     time.Minute,
			},
			wantErr: true,
		},
		{
			name:    "zero initial backoff",
			client:  client,
			runtime: runtime,
			cfg: Config{
				Interval:   time.Minute,
				RPCTimeout: time.Second,
				MaxBackoff: time.Minute,
			},
			wantErr: true,
		},
		{
			name:    "maximum backoff smaller than initial",
			client:  client,
			runtime: runtime,
			cfg: Config{
				Interval:       time.Minute,
				RPCTimeout:     time.Second,
				InitialBackoff: 10 * time.Second,
				MaxBackoff:     time.Second,
			},
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h, err := New(tt.client, tt.runtime, tt.cfg, nil)

			if tt.wantErr {
				if err == nil {
					t.Fatal("New() expected error, got nil")
				}
				return
			}

			if err != nil {
				t.Fatalf("New() unexpected error: %v", err)
			}

			if h == nil {
				t.Fatal("New() returned nil heartbeat")
			}

			if h.logger == nil {
				t.Fatal("New() did not initialize logger")
			}
		})
	}
}

func TestSend_NoNewConfiguration(t *testing.T) {
	client := &fakeManagementClient{
		heartbeatReply: transport.HeartbeatReply{
			LatestConfigRevision: 5,
		},
	}

	runtime := &fakeRuntimeConfiguration{
		current: state.AgentConfiguration{
			Revision: 5,
		},
	}

	h := newTestHeartbeat(t, client, runtime)

	err := h.send(context.Background())
	if err != nil {
		t.Fatalf("send() error = %v", err)
	}

	if client.heartbeatCalls != 1 {
		t.Fatalf("heartbeat calls = %d, want 1", client.heartbeatCalls)
	}

	if client.heartbeatRev != 5 {
		t.Fatalf("heartbeat revision = %d, want 5", client.heartbeatRev)
	}

	if client.configCalls != 0 {
		t.Fatalf("configuration calls = %d, want 0", client.configCalls)
	}

	if runtime.updateCalls != 0 {
		t.Fatalf("runtime updates = %d, want 0", runtime.updateCalls)
	}
}

func TestSend_AppliesNewConfiguration(t *testing.T) {
	newConfig := state.AgentConfiguration{
		Revision: 6,
		Sources: []state.Source{
			{
				ID:           "source-1",
				RootPath:     "/data",
				ScanInterval: 300,
				MaxFileSize:  1024 * 1024,
				Enabled:      true,
			},
		},
	}

	client := &fakeManagementClient{
		heartbeatReply: transport.HeartbeatReply{
			LatestConfigRevision: 6,
		},
		configReply: newConfig,
	}

	runtime := &fakeRuntimeConfiguration{
		current: state.AgentConfiguration{
			Revision: 5,
		},
	}

	h := newTestHeartbeat(t, client, runtime)

	err := h.send(context.Background())
	if err != nil {
		t.Fatalf("send() error = %v", err)
	}

	if client.heartbeatRev != 5 {
		t.Fatalf("heartbeat revision = %d, want 5", client.heartbeatRev)
	}

	if client.configCalls != 1 {
		t.Fatalf("configuration calls = %d, want 1", client.configCalls)
	}

	if client.configRev != 5 {
		t.Fatalf("configuration request revision = %d, want 5", client.configRev)
	}

	if runtime.updateCalls != 1 {
		t.Fatalf("runtime updates = %d, want 1", runtime.updateCalls)
	}

	if runtime.updated.Revision != 6 {
		t.Fatalf("updated revision = %d, want 6", runtime.updated.Revision)
	}

	if runtime.current.Revision != 6 {
		t.Fatalf("current revision = %d, want 6", runtime.current.Revision)
	}

	if len(runtime.current.Sources) != 1 {
		t.Fatalf("source count = %d, want 1", len(runtime.current.Sources))
	}
}

func TestSend_AcceptsNewerSnapshotThanHeartbeatReply(t *testing.T) {
	client := &fakeManagementClient{
		heartbeatReply: transport.HeartbeatReply{
			LatestConfigRevision: 6,
		},
		configReply: state.AgentConfiguration{
			Revision: 7,
		},
	}

	runtime := &fakeRuntimeConfiguration{
		current: state.AgentConfiguration{
			Revision: 5,
		},
	}

	h := newTestHeartbeat(t, client, runtime)

	if err := h.send(context.Background()); err != nil {
		t.Fatalf("send() error = %v", err)
	}

	if runtime.current.Revision != 7 {
		t.Fatalf("current revision = %d, want 7", runtime.current.Revision)
	}
}

func TestSend_EmptyConfiguration(t *testing.T) {
	client := &fakeManagementClient{
		heartbeatReply: transport.HeartbeatReply{
			LatestConfigRevision: 6,
		},
		configReply: state.AgentConfiguration{
			Revision: 6,
			Sources:  nil,
		},
	}

	runtime := &fakeRuntimeConfiguration{
		current: state.AgentConfiguration{
			Revision: 5,
		},
	}

	h := newTestHeartbeat(t, client, runtime)

	if err := h.send(context.Background()); err != nil {
		t.Fatalf("send() error = %v", err)
	}

	if runtime.current.Revision != 6 {
		t.Fatalf("current revision = %d, want 6", runtime.current.Revision)
	}

	if len(runtime.current.Sources) != 0 {
		t.Fatalf("source count = %d, want 0", len(runtime.current.Sources))
	}
}


func TestSend_RuntimeReadFailure(t *testing.T) {
	client := &fakeManagementClient{}

	runtime := &fakeRuntimeConfiguration{
		currentErr: errors.New("database unavailable"),
	}

	h := newTestHeartbeat(t, client, runtime)

	err := h.send(context.Background())
	if err == nil {
		t.Fatal("send() expected error, got nil")
	}

	if client.heartbeatCalls != 0 {
		t.Fatalf("heartbeat calls = %d, want 0", client.heartbeatCalls)
	}
}

func TestSend_HeartbeatFailure(t *testing.T) {
	client := &fakeManagementClient{
		heartbeatErr: errors.New("connection refused"),
	}

	runtime := &fakeRuntimeConfiguration{
		current: state.AgentConfiguration{
			Revision: 5,
		},
	}

	h := newTestHeartbeat(t, client, runtime)

	err := h.send(context.Background())
	if err == nil {
		t.Fatal("send() expected error, got nil")
	}

	if client.configCalls != 0 {
		t.Fatalf("configuration calls = %d, want 0", client.configCalls)
	}
}

func TestSend_ConfigurationFetchFailure(t *testing.T) {
	client := &fakeManagementClient{
		heartbeatReply: transport.HeartbeatReply{
			LatestConfigRevision: 6,
		},
		configErr: errors.New("configuration unavailable"),
	}

	runtime := &fakeRuntimeConfiguration{
		current: state.AgentConfiguration{
			Revision: 5,
		},
	}

	h := newTestHeartbeat(t, client, runtime)

	err := h.send(context.Background())
	if err == nil {
		t.Fatal("send() expected error, got nil")
	}

	if runtime.updateCalls != 0 {
		t.Fatalf("runtime updates = %d, want 0", runtime.updateCalls)
	}

	if runtime.current.Revision != 5 {
		t.Fatalf("current revision = %d, want 5", runtime.current.Revision)
	}
}

func TestSend_RuntimeUpdateFailure(t *testing.T) {
	client := &fakeManagementClient{
		heartbeatReply: transport.HeartbeatReply{
			LatestConfigRevision: 6,
		},
		configReply: state.AgentConfiguration{
			Revision: 6,
		},
	}

	runtime := &fakeRuntimeConfiguration{
		current: state.AgentConfiguration{
			Revision: 5,
		},
		updateErr: errors.New("failed to persist configuration"),
	}

	h := newTestHeartbeat(t, client, runtime)

	err := h.send(context.Background())
	if err == nil {
		t.Fatal("send() expected error, got nil")
	}

	if runtime.updateCalls != 1 {
		t.Fatalf("runtime updates = %d, want 1", runtime.updateCalls)
	}

	if runtime.current.Revision != 5 {
		t.Fatalf("current revision = %d, want 5", runtime.current.Revision)
	}
}

func TestSend_RejectsNegativeLocalRevision(t *testing.T) {
	client := &fakeManagementClient{}

	runtime := &fakeRuntimeConfiguration{
		current: state.AgentConfiguration{
			Revision: -1,
		},
	}

	h := newTestHeartbeat(t, client, runtime)

	if err := h.send(context.Background()); err == nil {
		t.Fatal("send() expected error, got nil")
	}

	if client.heartbeatCalls != 0 {
		t.Fatalf("heartbeat calls = %d, want 0", client.heartbeatCalls)
	}
}

func TestSend_RejectsNegativeServerRevision(t *testing.T) {
	client := &fakeManagementClient{
		heartbeatReply: transport.HeartbeatReply{
			LatestConfigRevision: -1,
		},
	}

	runtime := &fakeRuntimeConfiguration{
		current: state.AgentConfiguration{
			Revision: 0,
		},
	}

	h := newTestHeartbeat(t, client, runtime)

	if err := h.send(context.Background()); err == nil {
		t.Fatal("send() expected error, got nil")
	}
}

func TestSend_RejectsServerRevisionBehindLocal(t *testing.T) {
	client := &fakeManagementClient{
		heartbeatReply: transport.HeartbeatReply{
			LatestConfigRevision: 4,
		},
	}

	runtime := &fakeRuntimeConfiguration{
		current: state.AgentConfiguration{
			Revision: 5,
		},
	}

	h := newTestHeartbeat(t, client, runtime)

	if err := h.send(context.Background()); err == nil {
		t.Fatal("send() expected error, got nil")
	}

	if client.configCalls != 0 {
		t.Fatalf("configuration calls = %d, want 0", client.configCalls)
	}
}

func TestSend_RejectsConfigurationOlderThanServerRevision(t *testing.T) {
	client := &fakeManagementClient{
		heartbeatReply: transport.HeartbeatReply{
			LatestConfigRevision: 7,
		},
		configReply: state.AgentConfiguration{
			Revision: 6,
		},
	}

	runtime := &fakeRuntimeConfiguration{
		current: state.AgentConfiguration{
			Revision: 5,
		},
	}

	h := newTestHeartbeat(t, client, runtime)

	if err := h.send(context.Background()); err == nil {
		t.Fatal("send() expected error, got nil")
	}

	if runtime.updateCalls != 0 {
		t.Fatalf("runtime updates = %d, want 0", runtime.updateCalls)
	}
}

func TestSend_RejectsConfigurationNotNewerThanLocal(t *testing.T) {
	client := &fakeManagementClient{
		heartbeatReply: transport.HeartbeatReply{
			LatestConfigRevision: 6,
		},
		configReply: state.AgentConfiguration{
			Revision: 5,
		},
	}

	runtime := &fakeRuntimeConfiguration{
		current: state.AgentConfiguration{
			Revision: 5,
		},
	}

	h := newTestHeartbeat(t, client, runtime)

	if err := h.send(context.Background()); err == nil {
		t.Fatal("send() expected error, got nil")
	}

	if runtime.updateCalls != 0 {
		t.Fatalf("runtime updates = %d, want 0", runtime.updateCalls)
	}
}

func TestRun_CancelledContext(t *testing.T) {
	client := &fakeManagementClient{}

	runtime := &fakeRuntimeConfiguration{
		current: state.AgentConfiguration{
			Revision: 5,
		},
	}

	h := newTestHeartbeat(t, client, runtime)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	if err := h.Run(ctx); err != nil {
		t.Fatalf("Run() error = %v, want nil", err)
	}

	if client.heartbeatCalls != 0 {
		t.Fatalf("heartbeat calls = %d, want 0", client.heartbeatCalls)
	}
}

func TestNextBackoff(t *testing.T) {
	tests := []struct {
		name     string
		current  time.Duration
		maximum  time.Duration
		expected time.Duration
	}{
		{
			name:     "double",
			current:  time.Second,
			maximum:  time.Minute,
			expected: 2 * time.Second,
		},
		{
			name:     "cap at maximum",
			current:  40 * time.Second,
			maximum:  time.Minute,
			expected: time.Minute,
		},
		{
			name:     "already at maximum",
			current:  time.Minute,
			maximum:  time.Minute,
			expected: time.Minute,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := nextBackoff(tt.current, tt.maximum)
			if got != tt.expected {
				t.Fatalf("nextBackoff() = %v, want %v", got, tt.expected)
			}
		})
	}
}

func TestWithJitter(t *testing.T) {
	base := 10 * time.Second

	got := withJitter(base)

	minimum := time.Duration(float64(base) * 0.8)
	maximum := time.Duration(float64(base) * 1.2)

	if got < minimum || got > maximum {
		t.Fatalf("withJitter() = %v, want between %v and %v",
			got, minimum, maximum)
	}
}