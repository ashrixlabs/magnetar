package repotest

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/ashrixlabs/magnetar/internal/agent"
	"github.com/ashrixlabs/magnetar/internal/repository"
	"github.com/ashrixlabs/magnetar/internal/repository/factory"
	"github.com/google/uuid"
)

func seedSource(t *testing.T, ctx context.Context, h *SharedRepoForDBBackends, repos *factory.Repositories, agentID string) string {
	t.Helper()

	id := uuid.NewString()
	err := repos.Sources.Create(ctx, agent.CreateSourceParams{
		ID:              id,
		AgentID:         agentID,
		Name:            "test-source",
		RootPathLabel:   "/data",
		ScanIntervalSec: 300,
		MaxFileBytes:    10 * 1024 * 1024,
	})
	if err != nil {
		t.Fatalf("create test source: %v", err)
	}

	t.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(
			context.Background(), 5*time.Second,
		)
		defer cancel()

		if err := h.DeleteSourceAgent(cleanupCtx, agentID); err != nil {
			t.Errorf("delete test source of agent: %v", err)
		}
	})
	return id
}

func runSourceSuite(t *testing.T, newHarness func(t *testing.T) *SharedRepoForDBBackends) {
	h := newHarness(t)
	ctx := context.Background()
	created, _ := seedAgent(t, ctx, h, h.Repos, "src-agent")
	agentID := created.ID

	s1 := agent.CreateSourceParams{
		ID:              uuid.NewString(),
		AgentID:         agentID,
		Name:            "docs",
		RootPathLabel:   "/var/docs",
		ScanIntervalSec: 60,
		MaxFileBytes:    1024,
	}
	s2 := agent.CreateSourceParams{
		ID:              uuid.NewString(),
		AgentID:         agentID,
		Name:            "logs",
		RootPathLabel:   "/var/logs",
		ScanIntervalSec: 120,
		MaxFileBytes:    2048,
	}

	if err := h.Repos.Sources.Create(ctx, s1); err != nil {
		t.Fatalf("Create s1: %v", err)
	}
	if err := h.Repos.Sources.Create(ctx, s2); err != nil {
		t.Fatalf("Create s2: %v", err)
	}

	got, err := h.Repos.Sources.GetByID(ctx, s1.ID)
	if err != nil {
		t.Fatalf("GetByID: %v", err)
	}
	if !got.Enabled || got.Name != "docs" || got.MaxFileBytes != 1024 {
		t.Fatalf("unexpected source: %+v", got)
	}

	if err := h.Repos.Sources.ToggleEnabled(ctx, s1.ID, false); err != nil {
		t.Fatalf("SetEnabled: %v", err)
	}
	got, err = h.Repos.Sources.GetByID(ctx, s1.ID)
	if err != nil {
		t.Fatalf("GetByID after disable: %v", err)
	}
	if got.Enabled {
		t.Fatal("expected source to be disabled")
	}

	list, err := h.Repos.Sources.ListByAgent(ctx, agentID)
	if err != nil {
		t.Fatalf("ListByAgent: %v", err)
	}
	if len(list) != 2 {
		t.Fatalf("ListByAgent len = %d, want 2", len(list))
	}

	if _, err := h.Repos.Sources.GetByID(ctx, uuid.NewString()); !errors.Is(err, repository.ErrNotFound) {
		t.Fatalf("GetByID unknown err = %v, want ErrNotFound", err)
	}
	if err := h.Repos.Sources.ToggleEnabled(ctx, uuid.NewString(), true); !errors.Is(err, repository.ErrNotFound) {
		t.Fatalf("SetEnabled unknown err = %v, want ErrNotFound", err)
	}

	t.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(
			context.Background(), 5*time.Second,
		)
		defer cancel()

		if err := h.DeleteSourceAgent(cleanupCtx, agentID); err != nil {
			t.Errorf("delete test source of agent: %v", err)
		}
	})
}
