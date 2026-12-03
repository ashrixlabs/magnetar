package grpc

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/ashrixlabs/magnetar/internal/agent"
	"github.com/ashrixlabs/magnetar/internal/management"
	magnetarv1 "github.com/ashrixlabs/magnetar/proto/gen"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type mockManagementService struct {
	heartbeatResult management.HeartbeatResult
	configResult    management.ConfigResult

	heartbeatAgentID string
	configAgentID    string
	knownRevision    int64

	heartbeatErr error
	configErr    error
}

func (m *mockManagementService) Heartbeat(
	_ context.Context,
	agentID string,
	appliedRevision int64,
) (management.HeartbeatResult, error) {
	m.heartbeatAgentID = agentID
	return m.heartbeatResult, m.heartbeatErr
}

func (m *mockManagementService) GetConfig(
	_ context.Context,
	agentID string,
	revision int64,
) (management.ConfigResult, error) {
	m.configAgentID = agentID
	m.knownRevision = revision
	return m.configResult, m.configErr
}

func authenticatedContext(agentID string) context.Context {
	return agent.ContextWithPrincipal(
		context.Background(),
		agent.Principal{AgentID: agentID},
	)
}

func TestManagementHandler_Heartbeat(t *testing.T) {
	now := time.Date(2026, 11, 29, 6, 0, 0, 0, time.UTC)

	service := &mockManagementService{
		heartbeatResult: management.HeartbeatResult{
			ServerTime:           now,
			LatestConfigRevision: 7,
		},
	}

	handler := NewManagementHandler(service)

	response, err := handler.Heartbeat(
		authenticatedContext("agent-123"),
		&magnetarv1.HeartbeatRequest{},
	)
	if err != nil {
		t.Fatal(err)
	}

	if response.ServerTime.AsTime().Unix() != now.Unix() {
		t.Fatalf(
			"expected server time %d, got %d",
			now.Unix(),
			response.ServerTime.AsTime().Unix(),
		)
	}

	if response.LatestConfigRevision != 7 {
		t.Fatalf(
			"expected revision 7, got %d",
			response.LatestConfigRevision,
		)
	}

	if service.heartbeatAgentID != "agent-123" {
		t.Fatalf(
			"unexpected agent identity: %s",
			service.heartbeatAgentID,
		)
	}
}

func TestManagementHandler_HeartbeatRequiresPrincipal(t *testing.T) {
	handler := NewManagementHandler(&mockManagementService{})

	_, err := handler.Heartbeat(
		context.Background(),
		&magnetarv1.HeartbeatRequest{},
	)

	if status.Code(err) != codes.Unauthenticated {
		t.Fatalf("expected Unauthenticated, got %v", err)
	}
}

func TestManagementHandler_GetConfig(t *testing.T) {
	config := json.RawMessage(`{
        "schema_version": 1,
        "sources": []
    }`)

	service := &mockManagementService{
		configResult: management.ConfigResult{
			Revision:    5,
			Config:      config,
			UpdatedAt:   time.Now(),
			NotModified: false,
		},
	}

	handler := NewManagementHandler(service)

	response, err := handler.GetConfig(
		authenticatedContext("agent-123"),
		&magnetarv1.GetConfigRequest{
			KnownRevision: 3,
		},
	)
	if err != nil {
		t.Fatal(err)
	}

	if response.Revision != 5 {
		t.Fatalf("expected revision 5, got %d", response.Revision)
	}

	if response.NotModified {
		t.Fatal("expected changed configuration")
	}

	if string(response.ConfigJson) != string(config) {
		t.Fatalf("unexpected config: %s", response.ConfigJson)
	}

	if service.configAgentID != "agent-123" {
		t.Fatalf("unexpected agent ID: %s", service.configAgentID)
	}

	if service.knownRevision != 3 {
		t.Fatalf(
			"expected known revision 3, got %d",
			service.knownRevision,
		)
	}
}

func TestManagementHandler_GetConfigNotModified(t *testing.T) {
	service := &mockManagementService{
		configResult: management.ConfigResult{
			Revision:    5,
			NotModified: true,
		},
	}

	handler := NewManagementHandler(service)

	response, err := handler.GetConfig(
		authenticatedContext("agent-123"),
		&magnetarv1.GetConfigRequest{
			KnownRevision: 5,
		},
	)
	if err != nil {
		t.Fatal(err)
	}

	if !response.NotModified {
		t.Fatal("expected unchanged response")
	}

	if len(response.ConfigJson) != 0 {
		t.Fatal("expected empty config payload")
	}
}

func TestManagementHandler_GetConfigRequiresPrincipal(t *testing.T) {
	handler := NewManagementHandler(&mockManagementService{})

	_, err := handler.GetConfig(
		context.Background(),
		&magnetarv1.GetConfigRequest{},
	)

	if status.Code(err) != codes.Unauthenticated {
		t.Fatalf("expected Unauthenticated, got %v", err)
	}
}
