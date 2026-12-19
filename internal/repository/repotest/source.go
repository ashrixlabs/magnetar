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

	t.Run("List", func(t *testing.T) {
		h := newHarness(t)
		ctx := context.Background()

		a1, _ := seedAgent(t, ctx, h, h.Repos, "src-list-agent-1")
		a2, _ := seedAgent(t, ctx, h, h.Repos, "src-list-agent-2")
		t.Cleanup(func() {
			cleanupCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = h.DeleteSourceAgent(cleanupCtx, a1.ID)
			_ = h.DeleteSourceAgent(cleanupCtx, a2.ID)
		})

		src1 := seedSource(t, ctx, h, h.Repos, a1.ID)
		src2 := seedSource(t, ctx, h, h.Repos, a1.ID)
		src3 := seedSource(t, ctx, h, h.Repos, a1.ID)
		_ = seedSource(t, ctx, h, h.Repos, a2.ID)

		if err := h.Repos.Sources.ToggleEnabled(ctx, src2, false); err != nil {
			t.Fatalf("ToggleEnabled: %v", err)
		}

		if _, err := h.Repos.Sources.List(ctx, agent.ListSourcesFilter{
			Cursor: "bad-cursor",
		}); !errors.Is(err, repository.ErrInvalidCursor) {
			t.Fatalf("List invalid cursor err = %v, want ErrInvalidCursor", err)
		}

		page1, err := h.Repos.Sources.List(ctx, agent.ListSourcesFilter{
			AgentID: a1.ID,
			Limit:   2,
		})
		if err != nil {
			t.Fatalf("List page 1: %v", err)
		}
		if len(page1.Items) != 2 || page1.NextCursor == "" {
			t.Fatalf("unexpected page 1: %+v", page1)
		}

		page2, err := h.Repos.Sources.List(ctx, agent.ListSourcesFilter{
			AgentID: a1.ID,
			Limit:   2,
			Cursor:  page1.NextCursor,
		})
		if err != nil {
			t.Fatalf("List page 2: %v", err)
		}
		if len(page2.Items) != 1 || page2.NextCursor != "" {
			t.Fatalf("unexpected page 2: %+v", page2)
		}

		gotIDs := []string{page1.Items[0].ID, page1.Items[1].ID, page2.Items[0].ID}
		if gotIDs[0] != src1 || gotIDs[1] != src2 || gotIDs[2] != src3 {
			t.Fatalf("got IDs = %v, want [%s %s %s]", gotIDs, src1, src2, src3)
		}

		activeTrue := true
		activeRes, err := h.Repos.Sources.List(ctx, agent.ListSourcesFilter{
			AgentID:  a1.ID,
			IsActive: &activeTrue,
		})
		if err != nil {
			t.Fatalf("List active=true: %v", err)
		}
		if len(activeRes.Items) != 2 || activeRes.Items[0].ID != src1 || activeRes.Items[1].ID != src3 {
			t.Fatalf("unexpected active=true items: %+v", activeRes.Items)
		}

		activeFalse := false
		inactiveRes, err := h.Repos.Sources.List(ctx, agent.ListSourcesFilter{
			AgentID:  a1.ID,
			IsActive: &activeFalse,
		})
		if err != nil {
			t.Fatalf("List active=false: %v", err)
		}
		if len(inactiveRes.Items) != 1 || inactiveRes.Items[0].ID != src2 {
			t.Fatalf("unexpected active=false items: %+v", inactiveRes.Items)
		}
	})

	t.Run("Update", func(t *testing.T) {
		h := newHarness(t)
		ctx := context.Background()

		a, _ := seedAgent(t, ctx, h, h.Repos, "src-update-agent")
		srcID := seedSource(t, ctx, h, h.Repos, a.ID)

		unchanged, err := h.Repos.Sources.Update(ctx, agent.UpdateSourceParams{ID: srcID})
		if err != nil {
			t.Fatalf("Update no-op: %v", err)
		}
		if unchanged.Name != "test-source" || !unchanged.Enabled {
			t.Fatalf("unexpected no-op source: %+v", unchanged)
		}

		newName := "updated-docs"
		newRoot := "/srv/docs"
		newActive := false
		newInterval := int32(900)
		newMaxBytes := int64(4096)

		updated, err := h.Repos.Sources.Update(ctx, agent.UpdateSourceParams{
			ID:              srcID,
			Name:            &newName,
			RootPathLabel:   &newRoot,
			IsActive:        &newActive,
			ScanIntervalSec: &newInterval,
			MaxFileBytes:    &newMaxBytes,
		})
		if err != nil {
			t.Fatalf("Update all fields: %v", err)
		}
		if updated.Name != newName ||
			updated.RootPathLabel != newRoot ||
			updated.Enabled != newActive ||
			updated.ScanIntervalSec != newInterval ||
			updated.MaxFileBytes != newMaxBytes {
			t.Fatalf("unexpected updated source: %+v", updated)
		}

		got, err := h.Repos.Sources.GetByID(ctx, srcID)
		if err != nil {
			t.Fatalf("GetByID after Update: %v", err)
		}
		if got.Name != newName || got.RootPathLabel != newRoot || got.Enabled != newActive ||
			got.ScanIntervalSec != newInterval || got.MaxFileBytes != newMaxBytes {
			t.Fatalf("persisted source mismatch: %+v", got)
		}

		if _, err := h.Repos.Sources.Update(ctx, agent.UpdateSourceParams{
			ID:   uuid.NewString(),
			Name: &newName,
		}); !errors.Is(err, repository.ErrNotFound) {
			t.Fatalf("Update unknown err = %v, want ErrNotFound", err)
		}
	})

	t.Run("Delete", func(t *testing.T) {
		h := newHarness(t)
		ctx := context.Background()

		a, _ := seedAgent(t, ctx, h, h.Repos, "src-delete-agent")
		srcID := seedSource(t, ctx, h, h.Repos, a.ID)

		if err := h.Repos.Sources.Delete(ctx, srcID); err != nil {
			t.Fatalf("Delete unused source: %v", err)
		}
		if _, err := h.Repos.Sources.GetByID(ctx, srcID); !errors.Is(err, repository.ErrNotFound) {
			t.Fatalf("GetByID after Delete err = %v, want ErrNotFound", err)
		}

		if err := h.Repos.Sources.Delete(ctx, uuid.NewString()); !errors.Is(err, repository.ErrNotFound) {
			t.Fatalf("Delete unknown err = %v, want ErrNotFound", err)
		}

		f := newUploadTestFixture(t, ctx, h)
		_ = createUploadTestSession(t, h.Repos, f)
		if err := h.Repos.Sources.Delete(ctx, f.sourceID); !errors.Is(err, agent.ErrSourceInUse) {
			t.Fatalf("Delete in-use source err = %v, want ErrSourceInUse", err)
		}
		if _, err := h.Repos.Sources.GetByID(ctx, f.sourceID); err != nil {
			t.Fatalf("in-use source should still exist: %v", err)
		}
	})
}
