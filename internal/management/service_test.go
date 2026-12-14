package management_test

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/ashrixlabs/magnetar/internal/management"
	"github.com/ashrixlabs/magnetar/internal/testutil"
)

const testMaxConfigSize = 1 << 20

func newTestService(t *testing.T) (
	*management.Service,
	testutil.TestDB,
	*testutil.DecoratedRepositories,
	string,
) {
	t.Helper()

	db := testutil.NewTestDB(t)
	created := db.SeedAgent(t, "management-test-agent")
	decorated := db.Decorated()
	service := management.NewService(decorated.Agents, decorated.AgentConfigs)

	return service, db, decorated, created.ID
}

func createConfigRevisions(t *testing.T, service *management.Service, agentID string, count int) {
	t.Helper()

	for i := range count {
		config := json.RawMessage(`{"schema_version":1}`)
		if _, err := service.SetConfig(context.Background(), agentID, config); err != nil {
			t.Fatalf("create config revision %d: %v", i+1, err)
		}
	}
}

func TestHeartbeat(t *testing.T) {
	service, db, _, agentID := newTestService(t)

	before := time.Now().UTC()
	result, err := service.Heartbeat(context.Background(), agentID, 0)
	after := time.Now().UTC()
	if err != nil {
		t.Fatal(err)
	}

	if result.ServerTime.Before(before) || result.ServerTime.After(after) {
		t.Fatalf("server time %v is outside call interval [%v, %v]", result.ServerTime, before, after)
	}
	if result.LatestConfigRevision != 0 {
		t.Fatalf("expected revision 0, got %d", result.LatestConfigRevision)
	}

	created, err := db.Repositories().Agents.GetByID(context.Background(), agentID)
	if err != nil {
		t.Fatalf("load agent after heartbeat: %v", err)
	}
	if created.LastSeenAt == nil || time.Since(*created.LastSeenAt) > time.Second {
		t.Fatalf("last-seen timestamp was not updated: %v", created.LastSeenAt)
	}
}

func TestHeartbeatReturnsAssignedRevision(t *testing.T) {
	service, db, _, agentID := newTestService(t)
	createConfigRevisions(t, service, agentID, 4)

	result, err := service.Heartbeat(context.Background(), agentID, 4)
	if err != nil {
		t.Fatal(err)
	}
	if result.LatestConfigRevision != 4 {
		t.Fatalf("expected revision 4, got %d", result.LatestConfigRevision)
	}

	created, err := db.Repositories().Agents.GetByID(context.Background(), agentID)
	if err != nil {
		t.Fatalf("load agent after heartbeat: %v", err)
	}
	if created.ConfigRevision != 4 {
		t.Fatalf("applied config revision = %d, want 4", created.ConfigRevision)
	}
}

func TestHeartbeatRejectsEmptyAgentID(t *testing.T) {
	service, _, _, _ := newTestService(t)

	_, err := service.Heartbeat(context.Background(), "", 1)
	if err == nil {
		t.Fatal("expected error")
	}
}

func TestHeartbeatPropagatesLastSeenError(t *testing.T) {
	service, _, decorated, agentID := newTestService(t)
	injected := errors.New("database unavailable")
	decorated.Agents.UpdateLastSeenFn = func(context.Context, string, time.Time) error {
		return injected
	}

	_, err := service.Heartbeat(context.Background(), agentID, 0)
	if !errors.Is(err, injected) {
		t.Fatalf("Heartbeat() error = %v, want wrapped repository error", err)
	}
}

func TestGetConfigNotModified(t *testing.T) {
	service, _, _, agentID := newTestService(t)
	createConfigRevisions(t, service, agentID, 3)

	result, err := service.GetConfig(context.Background(), agentID, 3)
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
	service, _, _, agentID := newTestService(t)
	if _, err := service.SetConfig(
		context.Background(),
		agentID,
		json.RawMessage(`{"schema_version":1,"sources":[]}`),
	); err != nil {
		t.Fatal(err)
	}
	expected := json.RawMessage(`{"schema_version":2,"sources":[]}`)
	if _, err := service.SetConfig(context.Background(), agentID, expected); err != nil {
		t.Fatal(err)
	}

	result, err := service.GetConfig(context.Background(), agentID, 1)
	if err != nil {
		t.Fatal(err)
	}
	if result.NotModified {
		t.Fatal("unexpected not_modified")
	}
	if result.Revision != 2 {
		t.Fatalf("expected revision 2, got %d", result.Revision)
	}
	var gotMap, wantMap map[string]any
	if err := json.Unmarshal(result.Config, &gotMap); err != nil {
		t.Fatalf("Unmarshal actual config: %v", err)
	}

		if err := json.Unmarshal(expected, &wantMap); err != nil {
		t.Fatalf("Unmarshal expected config: %v", err)
	}
	if !reflect.DeepEqual(gotMap, wantMap) {
		t.Fatalf("unexpected config: %s", result.Config)
	}
}

func TestSetConfigCreatesRevision(t *testing.T) {
	service, db, _, agentID := newTestService(t)
	config := json.RawMessage(`{
        "schema_version": 1,
        "sources": []
    }`)

	result, err := service.SetConfig(context.Background(), agentID, config)
	if err != nil {
		t.Fatal(err)
	}
	if result.Revision != 1 {
		t.Fatalf("expected revision 1, got %d", result.Revision)
	}

	latest, err := db.Repositories().AgentConfigs.GetLatest(context.Background(), agentID)
	if err != nil {
		t.Fatalf("load latest config: %v", err)
	}

	var gotMap, wantMap map[string]any
	if err := json.Unmarshal(latest.Config, &gotMap); err != nil {
		t.Fatalf("Unmarshal actual config: %v", err)
	}

		if err := json.Unmarshal(config, &wantMap); err != nil {
		t.Fatalf("Unmarshal expected config: %v", err)
	}
	if latest.Revision != 1 || !reflect.DeepEqual(gotMap, wantMap) {
		t.Fatalf("persisted config = revision %d, %s; want revision 1, %s", latest.Revision, latest.Config, config)
	}
}

func TestSetConfigRejectsInvalidJSON(t *testing.T) {
	service, _, _, agentID := newTestService(t)

	_, err := service.SetConfig(context.Background(), agentID, json.RawMessage(`{"sources":`))
	if err == nil {
		t.Fatal("expected error")
	}
}

func TestSetConfigRejectsNonObjectJSON(t *testing.T) {
	service, _, _, agentID := newTestService(t)

	for _, config := range []string{
		`null`,
		`[]`,
		`"string"`,
		`123`,
	} {
		t.Run(config, func(t *testing.T) {
			_, err := service.SetConfig(context.Background(), agentID, json.RawMessage(config))
			if err == nil {
				t.Fatalf("expected error for %s", config)
			}
		})
	}
}

func TestSetConfigRejectsOversizedConfig(t *testing.T) {
	service, _, _, agentID := newTestService(t)

	config := make(json.RawMessage, testMaxConfigSize+1)
	for i := range config {
		config[i] = ' '
	}

	_, err := service.SetConfig(context.Background(), agentID, config)
	if err == nil {
		t.Fatal("expected size validation error")
	}
}
