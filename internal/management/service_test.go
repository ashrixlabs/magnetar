package management

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/ashrixlabs/magnetar/internal/repository"
)

type mockAgentRepo struct {
	lastSeen        time.Time
	err             error
}

func (m *mockAgentRepo) UpdateLastSeen(_ context.Context, _ string, at time.Time) error {
	if m.err != nil {
		return m.err
	}
	m.lastSeen = at
	return nil
}

type mockConfigRepo struct {
	current repository.AgentConfig
	history map[int64]repository.AgentConfig
	err     error
}

func (m *mockConfigRepo) GetLatest(_ context.Context, agentID string) (repository.AgentConfig, error) {
	if m.err != nil {
		return repository.AgentConfig{}, m.err
	}
	result := m.current
	result.AgentID = agentID
	return result, nil
}

func (m *mockConfigRepo) GetRevision(_ context.Context, _ string, revision int64) (repository.AgentConfig, error) {
	if m.err != nil {
		return repository.AgentConfig{}, m.err
	}
	result, ok := m.history[revision]
	if !ok {
		return repository.AgentConfig{}, errors.New("not found")
	}
	return result, nil
}

func (m *mockConfigRepo) CreateRevision(_ context.Context, agentID string, config json.RawMessage) (repository.AgentConfig, error) {
	if m.err != nil {
		return repository.AgentConfig{}, m.err
	}

	revision := m.current.Revision + 1
	now := time.Now().UTC()

	result := repository.AgentConfig{
		AgentID:   agentID,
		Revision:  revision,
		Config:    append(json.RawMessage(nil), config...),
		CreatedAt: now,
	}

	m.current = result

	if m.history == nil {
		m.history = make(map[int64]repository.AgentConfig)
	}
	m.history[revision] = result

	return result, nil
}

func (m *mockConfigRepo) UpdateAppliedRevision(ctx context.Context, _ string, appliedRevision int64) error {
	if m.err != nil {
		return m.err
	}

	m.current.Revision = appliedRevision
	return nil
}

func newTestService(t *testing.T) (*Service, *mockAgentRepo, *mockConfigRepo) {
	t.Helper()

	agents := &mockAgentRepo{}
	configs := &mockConfigRepo{
		current: repository.AgentConfig{
			Revision: 0,
			Config:   json.RawMessage(`{}`),
		},
	}

	service := NewService(agents, configs)

	return service, agents, configs
}

func TestHeartbeat(t *testing.T) {
	service, agents, _ := newTestService(t)

	expected := time.Date(
		2026, 11, 29, 6, 0, 0, 0, time.UTC,
	)
	service.now = func() time.Time {
		return expected
	}

	result, err := service.Heartbeat(
		context.Background(),
		"agent-1",
        0,
	)
	if err != nil {
		t.Fatal(err)
	}

	if !result.ServerTime.Equal(expected) {
		t.Fatalf("unexpected server time: %v", result.ServerTime)
	}

	if result.LatestConfigRevision != 0 {
		t.Fatalf(
			"expected revision 0, got %d",
			result.LatestConfigRevision,
		)
	}

	if !agents.lastSeen.Equal(expected) {
		t.Fatalf("last seen was not updated")
	}
}

func TestHeartbeatReturnsAssignedRevision(t *testing.T) {
	service, _, configs := newTestService(t)

	configs.current.Config = json.RawMessage(`{"schema_version":1}`)

	result, err := service.Heartbeat(
		context.Background(),
		"agent-1",
		4,
	)
	if err != nil {
		t.Fatal(err)
	}

	if result.LatestConfigRevision != 4 {
		t.Fatalf("expected revision 4, got %d",
			result.LatestConfigRevision)
	}
}

func TestHeartbeatRejectsEmptyAgentID(t *testing.T) {
	service, _, _ := newTestService(t)

	_, err := service.Heartbeat(context.Background(), "", 1)
	if err == nil {
		t.Fatal("expected error")
	}
}

func TestHeartbeatPropagatesLastSeenError(t *testing.T) {
	service, agents, _ := newTestService(t)
	agents.err = errors.New("database unavailable")

	_, err := service.Heartbeat(
		context.Background(),
		"agent-1",
        1,
	)
	if err == nil {
		t.Fatal("expected error")
	}
}

func TestGetConfigNotModified(t *testing.T) {
	service, _, configs := newTestService(t)

	configs.current.Revision = 3
	configs.current.Config = json.RawMessage(`{"schema_version":1}`)

	result, err := service.GetConfig(
		context.Background(),
		"agent-1",
		3,
	)
	if err != nil {
		t.Fatal(err)
	}

	if !result.NotModified {
		t.Fatal("expected not_modified")
	}

	if len(result.Config) != 0 {
		t.Fatal("did not expect configuration payload")
	}
}

func TestGetConfigReturnsAssignedSnapshot(t *testing.T) {
	service, _, configs := newTestService(t)

	expected := json.RawMessage(`{"schema_version":1,"sources":[]}`)
	configs.current.Revision = 2
	configs.current.Config = expected

	result, err := service.GetConfig(
		context.Background(),
		"agent-1",
		1,
	)
	if err != nil {
		t.Fatal(err)
	}

	if result.NotModified {
		t.Fatal("unexpected not_modified")
	}

	if result.Revision != 2 {
		t.Fatalf("expected revision 2, got %d", result.Revision)
	}

	if string(result.Config) != string(expected) {
		t.Fatalf("unexpected config: %s", result.Config)
	}
}

func TestSetConfigCreatesRevision(t *testing.T) {
	service, _, configs := newTestService(t)

	config := json.RawMessage(`{
        "schema_version": 1,
        "sources": []
    }`)

	result, err := service.SetConfig(
		context.Background(),
		"agent-1",
		config,
	)
	if err != nil {
		t.Fatal(err)
	}

	if result.Revision != 1 {
		t.Fatalf("expected revision 1, got %d", result.Revision)
	}

	if configs.current.Revision != 1 {
		t.Fatal("current revision was not updated")
	}
}

func TestSetConfigRejectsInvalidJSON(t *testing.T) {
	service, _, _ := newTestService(t)

	_, err := service.SetConfig(
		context.Background(),
		"agent-1",
		json.RawMessage(`{"sources":`),
	)
	if err == nil {
		t.Fatal("expected error")
	}
}

func TestSetConfigRejectsNonObjectJSON(t *testing.T) {
	service, _, _ := newTestService(t)

	for _, config := range []string{
		`null`,
		`[]`,
		`"string"`,
		`123`,
	} {
		t.Run(config, func(t *testing.T) {
			_, err := service.SetConfig(
				context.Background(),
				"agent-1",
				json.RawMessage(config),
			)
			if err == nil {
				t.Fatalf("expected error for %s", config)
			}
		})
	}
}

func TestSetConfigRejectsOversizedConfig(t *testing.T) {
	service, _, _ := newTestService(t)

	config := make(json.RawMessage, maxConfigSize+1)
	for i := range config {
		config[i] = ' '
	}

	_, err := service.SetConfig(
		context.Background(),
		"agent-1",
		config,
	)
	if err == nil {
		t.Fatal("expected size validation error")
	}
}
