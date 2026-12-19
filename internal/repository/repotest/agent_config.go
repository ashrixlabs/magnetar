package repotest

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/ashrixlabs/magnetar/internal/agent"
	"github.com/ashrixlabs/magnetar/internal/repository"
	"github.com/ashrixlabs/magnetar/internal/repository/factory"
	"github.com/google/uuid"
)

func createAgentConfigTestAgent(
	t *testing.T,
	shrepo *SharedRepoForDBBackends,
	ctx context.Context,
	repos *factory.Repositories,
) string {
	t.Helper()

	agentID := uuid.New().String()
	hash := sha256.Sum256([]byte(uuid.New().String()))

	_, err := repos.Agents.Create(ctx, agent.CreateAgentParams{
		ID:   agentID,
		Name: "agent-config-integration-test",
	}, hash[:])
	if err != nil {
		t.Fatalf("create test agent: %v", err)
	}

	t.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(
			context.Background(), 5*time.Second,
		)
		defer cancel()

		if err := shrepo.DeleteSeededAgent(cleanupCtx, agentID); err != nil {
			t.Errorf("delete test agent: %v", err)
		}
	})

	return agentID
}

func assertConfigName(t *testing.T, config agent.AgentConfig, expected string) {
	t.Helper()

	var got struct {
		Name string `json:"name"`
	}

	if err := json.Unmarshal(config.Config, &got); err != nil {
		t.Fatalf("unmarshal config: %v", err)
	}

	if got.Name != expected {
		t.Fatalf("expected config name %q, got %q", expected, got.Name)
	}
}

func assertAppliedRevision(t *testing.T, ctx context.Context, repo *factory.Repositories, agentID string, expected int64) {
	t.Helper()

	var got int64
	agent, err := repo.Agents.GetByID(ctx, agentID)
	if err != nil {
		t.Fatalf("get applied revision: %v", err)
	}

	if agent.ConfigRevision != expected {
		t.Fatalf("expected applied revision %d, got %d", expected, got)
	}
}

func runAgentConfigSuite(t *testing.T, shrepo func(t *testing.T) *SharedRepoForDBBackends) {
	t.Run("AgentConfig_GetApplied_InitialRevision", func(t *testing.T) {
		sharedRepo := shrepo(t)
		ctx := context.Background()

		agentID := createAgentConfigTestAgent(t, sharedRepo, ctx, sharedRepo.Repos)

		got, err := sharedRepo.Repos.AgentConfigs.GetApplied(ctx, agentID)
		if err != nil {
			t.Fatalf("get applied config: %v", err)
		}

		if got.Revision != 0 {
			t.Fatalf("expected revision 0, got %d", got.Revision)
		}

		if string(got.Config) != `{}` {
			t.Fatalf("expected empty config object, got %s", got.Config)
		}
	})

	t.Run("AgentConfig_CreateRevision", func(t *testing.T) {
		sharedRepo := shrepo(t)
		ctx := context.Background()

		agentID := createAgentConfigTestAgent(t, sharedRepo, ctx, sharedRepo.Repos)

		got, err := sharedRepo.Repos.AgentConfigs.CreateRevision(
			ctx,
			agentID,
			json.RawMessage(`{"name":"first-config"}`),
		)
		if err != nil {
			t.Fatalf("create config revision: %v", err)
		}

		if got.Revision != 1 {
			t.Fatalf("expected revision 1, got %d", got.Revision)
		}

		assertConfigName(t, got, "first-config")

		// Publishing a snapshot must not change the agent's applied revision.
		assertAppliedRevision(t, ctx, sharedRepo.Repos, agentID, 0)
	})

	t.Run("AgentConfig_GetApplied", func(t *testing.T) {
		sharedRepo := shrepo(t)
		ctx := context.Background()

		agentID := createAgentConfigTestAgent(t, sharedRepo, ctx, sharedRepo.Repos)

		first, err := sharedRepo.Repos.AgentConfigs.CreateRevision(
			ctx,
			agentID,
			json.RawMessage(`{"name":"revision-one"}`),
		)
		if err != nil {
			t.Fatalf("create revision one: %v", err)
		}

		second, err := sharedRepo.Repos.AgentConfigs.CreateRevision(
			ctx,
			agentID,
			json.RawMessage(`{"name":"revision-two"}`),
		)
		if err != nil {
			t.Fatalf("create revision two: %v", err)
		}

		// The agent acknowledges revision one.
		if err := sharedRepo.Repos.AgentConfigs.UpdateAppliedRevision(
			ctx, agentID, first.Revision,
		); err != nil {
			t.Fatalf("update applied revision: %v", err)
		}

		got, err := sharedRepo.Repos.AgentConfigs.GetApplied(ctx, agentID)
		if err != nil {
			t.Fatalf("get applied config: %v", err)
		}

		if got.Revision != first.Revision {
			t.Fatalf("expected applied revision %d, got %d",
				first.Revision, got.Revision)
		}

		assertConfigName(t, got, "revision-one")

		// Publishing revision two must not change what the agent has applied.
		if second.Revision != 2 {
			t.Fatalf("expected second revision 2, got %d", second.Revision)
		}

		assertAppliedRevision(t, ctx, sharedRepo.Repos, agentID, 1)
	})

	t.Run("AgentConfig_GetLatest", func(t *testing.T) {
		sharedRepo := shrepo(t)
		ctx := context.Background()

		agentID := createAgentConfigTestAgent(t, sharedRepo, ctx, sharedRepo.Repos)
		for i := 1; i <= 3; i++ {
			payload := json.RawMessage(fmt.Sprintf(
				`{"name":"revision-%d"}`, i,
			))

			if _, err := sharedRepo.Repos.AgentConfigs.CreateRevision(
				ctx, agentID, payload,
			); err != nil {
				t.Fatalf("create revision %d: %v", i, err)
			}
		}

		// Applied revision remains zero even though three snapshots exist.
		assertAppliedRevision(t, ctx, sharedRepo.Repos, agentID, 0)

		got, err := sharedRepo.Repos.AgentConfigs.GetLatest(ctx, agentID)
		if err != nil {
			t.Fatalf("get latest config: %v", err)
		}

		if got.Revision != 3 {
			t.Fatalf("expected latest revision 3, got %d", got.Revision)
		}

		assertConfigName(t, got, "revision-3")
	})

	t.Run("AgentConfig_GetRevision", func(t *testing.T) {
		sharedRepo := shrepo(t)
		ctx := context.Background()

		agentID := createAgentConfigTestAgent(t, sharedRepo, ctx, sharedRepo.Repos)

		for i := 1; i <= 3; i++ {
			payload := json.RawMessage(fmt.Sprintf(
				`{"name":"revision-%d"}`, i,
			))

			if _, err := sharedRepo.Repos.AgentConfigs.CreateRevision(
				ctx, agentID, payload,
			); err != nil {
				t.Fatalf("create revision %d: %v", i, err)
			}
		}

		got, err := sharedRepo.Repos.AgentConfigs.GetRevision(ctx, agentID, 1)
		if err != nil {
			t.Fatalf("get historical revision: %v", err)
		}

		if got.Revision != 1 {
			t.Fatalf("expected revision 1, got %d", got.Revision)
		}

		assertConfigName(t, got, "revision-1")
	})

	t.Run("AgentConfig_UpdateAppliedRevision", func(t *testing.T) {
		sharedRepo := shrepo(t)
		ctx := context.Background()

		agentID := createAgentConfigTestAgent(t, sharedRepo, ctx, sharedRepo.Repos)

		first, err := sharedRepo.Repos.AgentConfigs.CreateRevision(
			ctx,
			agentID,
			json.RawMessage(`{"name":"revision-one"}`),
		)
		if err != nil {
			t.Fatalf("create revision one: %v", err)
		}

		second, err := sharedRepo.Repos.AgentConfigs.CreateRevision(
			ctx,
			agentID,
			json.RawMessage(`{"name":"revision-two"}`),
		)
		if err != nil {
			t.Fatalf("create revision two: %v", err)
		}

		if err := sharedRepo.Repos.AgentConfigs.UpdateAppliedRevision(
			ctx, agentID, first.Revision,
		); err != nil {
			t.Fatalf("acknowledge revision one: %v", err)
		}

		assertAppliedRevision(t, ctx, sharedRepo.Repos, agentID, 1)

		if err := sharedRepo.Repos.AgentConfigs.UpdateAppliedRevision(
			ctx, agentID, second.Revision,
		); err != nil {
			t.Fatalf("acknowledge revision two: %v", err)
		}

		assertAppliedRevision(t, ctx, sharedRepo.Repos, agentID, 2)

		got, err := sharedRepo.Repos.AgentConfigs.GetApplied(ctx, agentID)
		if err != nil {
			t.Fatalf("get applied config: %v", err)
		}

		if got.Revision != 2 {
			t.Fatalf("expected applied revision 2, got %d", got.Revision)
		}
		assertConfigName(t, got, "revision-two")

	})

	t.Run("AgentConfig_UpdateAppliedRevision_NoRegression", func(t *testing.T) {
		sharedRepo := shrepo(t)
		ctx := context.Background()

		agentID := createAgentConfigTestAgent(t, sharedRepo, ctx, sharedRepo.Repos)
		for i := 1; i <= 3; i++ {
			payload := json.RawMessage(fmt.Sprintf(
				`{"name":"revision-%d"}`, i,
			))

			if _, err := sharedRepo.Repos.AgentConfigs.CreateRevision(
				ctx, agentID, payload,
			); err != nil {
				t.Fatalf("create revision %d: %v", i, err)
			}
		}

		if err := sharedRepo.Repos.AgentConfigs.UpdateAppliedRevision(ctx, agentID, 3); err != nil {
			t.Fatalf("acknowledge revision three: %v", err)
		}

		// Simulate a delayed heartbeat reporting revision one.
		if err := sharedRepo.Repos.AgentConfigs.UpdateAppliedRevision(ctx, agentID, 1); err != nil {
			t.Fatalf("process delayed heartbeat: %v", err)
		}

		assertAppliedRevision(t, ctx, sharedRepo.Repos, agentID, 3)
	})

	t.Run("AgentConfig_UpdateAppliedRevision_UnpublishedRevision", func(t *testing.T) {
		sharedRepo := shrepo(t)
		ctx := context.Background()

		agentID := createAgentConfigTestAgent(t, sharedRepo, ctx, sharedRepo.Repos)

		_, err := sharedRepo.Repos.AgentConfigs.CreateRevision(
			ctx,
			agentID,
			json.RawMessage(`{"name":"revision-one"}`),
		)
		if err != nil {
			t.Fatalf("create revision one: %v", err)
		}

		err = sharedRepo.Repos.AgentConfigs.UpdateAppliedRevision(ctx, agentID, 2)
		if !errors.Is(err, repository.ErrRevisionNotPublished) {
			t.Fatalf("expected ErrRevisionNotPublished, got %v", err)
		}

		assertAppliedRevision(t, ctx, sharedRepo.Repos, agentID, 0)
	})

	t.Run("AgentConfig_ConcurrentCreateRevision", func(t *testing.T) {
		sharedRepo := shrepo(t)
		ctx := context.Background()

		agentID := createAgentConfigTestAgent(t, sharedRepo, ctx, sharedRepo.Repos)
		ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
		defer cancel()

		const writers = 20

		revisions := make(chan int64, writers)
		errs := make(chan error, writers)

		var wg sync.WaitGroup

		for i := 0; i < writers; i++ {
			wg.Add(1)

			go func(index int) {
				defer wg.Done()

				payload := json.RawMessage(fmt.Sprintf(
					`{"name":"writer-%d"}`, index,
				))

				config, err := sharedRepo.Repos.AgentConfigs.CreateRevision(
					ctx, agentID, payload,
				)
				if err != nil {
					errs <- fmt.Errorf("writer %d: %w", index, err)
					return
				}

				revisions <- config.Revision
			}(i)
		}

		wg.Wait()
		close(revisions)
		close(errs)

		for err := range errs {
			t.Error(err)
		}

		assigned := make([]int64, 0, writers)
		for revision := range revisions {
			assigned = append(assigned, revision)
		}

		if len(assigned) != writers {
			t.Fatalf("expected %d successful revisions, got %d",
				writers, len(assigned))
		}

		sort.Slice(assigned, func(i, j int) bool {
			return assigned[i] < assigned[j]
		})

		for i, revision := range assigned {
			expected := int64(i + 1)
			if revision != expected {
				t.Fatalf("revision at index %d: got %d, want %d",
					i, revision, expected)
			}
		}

		snapshotCount := sharedRepo.CountAgentConfig(ctx, agentID)

		if snapshotCount != writers {
			t.Fatalf("expected %d snapshots, got %d", writers, snapshotCount)
		}

		assertAppliedRevision(t, ctx, sharedRepo.Repos, agentID, 0)
	})

	t.Run("AgentConfig_UnknownAgent", func(t *testing.T) {
		sharedRepo := shrepo(t)
		ctx := context.Background()
		unknownAgentID := uuid.New().String()

		_, err := sharedRepo.Repos.AgentConfigs.GetApplied(ctx, unknownAgentID)
		if !errors.Is(err, sql.ErrNoRows) {
			t.Errorf("GetApplied: expected pgx.ErrNoRows, got %v", err)
		}

		_, err = sharedRepo.Repos.AgentConfigs.GetLatest(ctx, unknownAgentID)
		if !errors.Is(err, sql.ErrNoRows) {
			t.Errorf("GetLatest: expected pgx.ErrNoRows, got %v", err)
		}

		_, err = sharedRepo.Repos.AgentConfigs.GetRevision(ctx, unknownAgentID, 1)
		if !errors.Is(err, sql.ErrNoRows) {
			t.Errorf("GetRevision: expected pgx.ErrNoRows, got %v", err)
		}

		_, err = sharedRepo.Repos.AgentConfigs.CreateRevision(
			ctx,
			unknownAgentID,
			json.RawMessage(`{"name":"unknown-agent"}`),
		)
		if !errors.Is(err, sql.ErrNoRows) {
			t.Errorf("CreateRevision: expected pgx.ErrNoRows, got %v", err)
		}

		err = sharedRepo.Repos.AgentConfigs.UpdateAppliedRevision(ctx, unknownAgentID, 1)
		if !errors.Is(err, sql.ErrNoRows) {
			t.Errorf("UpdateAppliedRevision: expected pgx.ErrNoRows, got %v", err)
		}
	})

	t.Run("AgentConfig_ListRevisions", func(t *testing.T) {
		sharedRepo := shrepo(t)
		ctx := context.Background()

		agentID := createAgentConfigTestAgent(t, sharedRepo, ctx, sharedRepo.Repos)

		empty, err := sharedRepo.Repos.AgentConfigs.ListRevisions(ctx, agentID, 10, "")
		if err != nil {
			t.Fatalf("ListRevisions empty: %v", err)
		}
		if len(empty.Items) != 0 || empty.NextCursor != "" {
			t.Fatalf("expected empty revisions, got %+v", empty)
		}

		for i := 1; i <= 5; i++ {
			payload := json.RawMessage(fmt.Sprintf(`{"name":"revision-%d"}`, i))
			if _, err := sharedRepo.Repos.AgentConfigs.CreateRevision(ctx, agentID, payload); err != nil {
				t.Fatalf("create revision %d: %v", i, err)
			}
		}

		for _, badCursor := range []string{"abc", "0", "-1"} {
			if _, err := sharedRepo.Repos.AgentConfigs.ListRevisions(ctx, agentID, 2, badCursor); !errors.Is(err, repository.ErrInvalidCursor) {
				t.Fatalf("ListRevisions(%q) err = %v, want ErrInvalidCursor", badCursor, err)
			}
		}

		page1, err := sharedRepo.Repos.AgentConfigs.ListRevisions(ctx, agentID, 2, "")
		if err != nil {
			t.Fatalf("ListRevisions page 1: %v", err)
		}
		if len(page1.Items) != 2 || page1.Items[0].Revision != 5 || page1.Items[1].Revision != 4 || page1.NextCursor != "4" {
			t.Fatalf("unexpected page 1: %+v", page1)
		}
		assertConfigName(t, page1.Items[0], "revision-5")

		page2, err := sharedRepo.Repos.AgentConfigs.ListRevisions(ctx, agentID, 2, page1.NextCursor)
		if err != nil {
			t.Fatalf("ListRevisions page 2: %v", err)
		}
		if len(page2.Items) != 2 || page2.Items[0].Revision != 3 || page2.Items[1].Revision != 2 || page2.NextCursor != "2" {
			t.Fatalf("unexpected page 2: %+v", page2)
		}

		page3, err := sharedRepo.Repos.AgentConfigs.ListRevisions(ctx, agentID, 2, page2.NextCursor)
		if err != nil {
			t.Fatalf("ListRevisions page 3: %v", err)
		}
		if len(page3.Items) != 1 || page3.Items[0].Revision != 1 || page3.NextCursor != "" {
			t.Fatalf("unexpected page 3: %+v", page3)
		}
		assertConfigName(t, page3.Items[0], "revision-1")
	})

}
