package repository

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"sort"
	"sync"

	"testing"
	"time"

	"uuid"

	"github.com/ashrixlabs/magnetar/internal/agent"
	"github.com/ashrixlabs/magnetar/internal/database"
	"github.com/ashrixlabs/magnetar/internal/management"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

func openTestDB(t *testing.T) *pgxpool.Pool {
	t.Helper()

	dsn := os.Getenv("MAGNETAR_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("MAGNETAR_TEST_DATABASE_URL is not set")
	}

	db, err := database.Open(t.Context(), database.Config{
		DSN:             dsn,
		MaxOpenConns:    10,
		MaxIdleConns:    5,
		ConnMaxLifetime: 30 * time.Minute,
		ConnMaxIdleTime: 5 * time.Minute,
		PingTimeout:     5 * time.Second,
	})
	if err != nil {
		t.Fatalf("open test database: %v", err)
	}

	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()

	if err := database.Migrate(ctx, db, slog.Default()); err != nil {
		db.Close()
		t.Fatalf("migrate test database: %v", err)
	}

	t.Cleanup(func() {
		db.Close()
	})

	return db
}

func createAgentConfigTestAgent(
	t *testing.T,
	ctx context.Context,
	db *pgxpool.Pool,
	repos *Repositories,
) string {
	t.Helper()

	agentID := uuid.New().String()
	hash := sha256.Sum256([]byte(uuid.New().String()))

	err := repos.Agents.Create(ctx, agent.CreateAgentParams{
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

		if _, err := db.Exec(
			cleanupCtx,
			`DELETE FROM agents WHERE id = $1`,
			agentID,
		); err != nil {
			t.Errorf("delete test agent: %v", err)
		}
	})

	return agentID
}

func newAgentConfigTestContext(t *testing.T) (*pgxpool.Pool, context.Context, *Repositories) {
	t.Helper()

	db := openTestDB(t)

	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	t.Cleanup(cancel)

	repos, err := NewRepositories(db)
	if err != nil {
		t.Fatalf("create repositories: %v", err)
	}

	return db, ctx, repos
}

func assertConfigName(t *testing.T, config management.AgentConfig, expected string) {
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

func assertAppliedRevision(t *testing.T, ctx context.Context, db *pgxpool.Pool, agentID string, expected int64) {
	t.Helper()

	var got int64
	err := db.QueryRow(
		ctx,
		`SELECT config_revision FROM agents WHERE id = $1`,
		agentID,
	).Scan(&got)
	if err != nil {
		t.Fatalf("get applied revision: %v", err)
	}

	if got != expected {
		t.Fatalf("expected applied revision %d, got %d", expected, got)
	}
}

func TestAgentConfig_GetApplied_InitialRevision(t *testing.T) {
	db, ctx, repos := newAgentConfigTestContext(t)
	agentID := createAgentConfigTestAgent(t, ctx, db, repos)

	got, err := repos.AgentConfigs.GetApplied(ctx, agentID)
	if err != nil {
		t.Fatalf("get applied config: %v", err)
	}

	if got.Revision != 0 {
		t.Fatalf("expected revision 0, got %d", got.Revision)
	}

	if string(got.Config) != `{}` {
		t.Fatalf("expected empty config object, got %s", got.Config)
	}
}

func TestAgentConfig_CreateRevision(t *testing.T) {
	db, ctx, repos := newAgentConfigTestContext(t)
	agentID := createAgentConfigTestAgent(t, ctx, db, repos)

	got, err := repos.AgentConfigs.CreateRevision(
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
	assertAppliedRevision(t, ctx, db, agentID, 0)
}

func TestAgentConfig_GetApplied(t *testing.T) {
	db, ctx, repos := newAgentConfigTestContext(t)
	agentID := createAgentConfigTestAgent(t, ctx, db, repos)

	first, err := repos.AgentConfigs.CreateRevision(
		ctx,
		agentID,
		json.RawMessage(`{"name":"revision-one"}`),
	)
	if err != nil {
		t.Fatalf("create revision one: %v", err)
	}

	second, err := repos.AgentConfigs.CreateRevision(
		ctx,
		agentID,
		json.RawMessage(`{"name":"revision-two"}`),
	)
	if err != nil {
		t.Fatalf("create revision two: %v", err)
	}

	// The agent acknowledges revision one.
	if err := repos.AgentConfigs.UpdateAppliedRevision(
		ctx, agentID, first.Revision,
	); err != nil {
		t.Fatalf("update applied revision: %v", err)
	}

	got, err := repos.AgentConfigs.GetApplied(ctx, agentID)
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

	assertAppliedRevision(t, ctx, db, agentID, 1)
}

func TestAgentConfig_GetLatest(t *testing.T) {
	db, ctx, repos := newAgentConfigTestContext(t)
	agentID := createAgentConfigTestAgent(t, ctx, db, repos)

	for i := 1; i <= 3; i++ {
		payload := json.RawMessage(fmt.Sprintf(
			`{"name":"revision-%d"}`, i,
		))

		if _, err := repos.AgentConfigs.CreateRevision(
			ctx, agentID, payload,
		); err != nil {
			t.Fatalf("create revision %d: %v", i, err)
		}
	}

	// Applied revision remains zero even though three snapshots exist.
	assertAppliedRevision(t, ctx, db, agentID, 0)

	got, err := repos.AgentConfigs.GetLatest(ctx, agentID)
	if err != nil {
		t.Fatalf("get latest config: %v", err)
	}

	if got.Revision != 3 {
		t.Fatalf("expected latest revision 3, got %d", got.Revision)
	}

	assertConfigName(t, got, "revision-3")
}

func TestAgentConfig_GetRevision(t *testing.T) {
	db, ctx, repos := newAgentConfigTestContext(t)
	agentID := createAgentConfigTestAgent(t, ctx, db, repos)

	for i := 1; i <= 3; i++ {
		payload := json.RawMessage(fmt.Sprintf(
			`{"name":"revision-%d"}`, i,
		))

		if _, err := repos.AgentConfigs.CreateRevision(
			ctx, agentID, payload,
		); err != nil {
			t.Fatalf("create revision %d: %v", i, err)
		}
	}

	got, err := repos.AgentConfigs.GetRevision(ctx, agentID, 1)
	if err != nil {
		t.Fatalf("get historical revision: %v", err)
	}

	if got.Revision != 1 {
		t.Fatalf("expected revision 1, got %d", got.Revision)
	}

	assertConfigName(t, got, "revision-1")
}

func TestAgentConfig_UpdateAppliedRevision(t *testing.T) {
	db, ctx, repos := newAgentConfigTestContext(t)
	agentID := createAgentConfigTestAgent(t, ctx, db, repos)

	first, err := repos.AgentConfigs.CreateRevision(
		ctx,
		agentID,
		json.RawMessage(`{"name":"revision-one"}`),
	)
	if err != nil {
		t.Fatalf("create revision one: %v", err)
	}

	second, err := repos.AgentConfigs.CreateRevision(
		ctx,
		agentID,
		json.RawMessage(`{"name":"revision-two"}`),
	)
	if err != nil {
		t.Fatalf("create revision two: %v", err)
	}

	if err := repos.AgentConfigs.UpdateAppliedRevision(
		ctx, agentID, first.Revision,
	); err != nil {
		t.Fatalf("acknowledge revision one: %v", err)
	}

	assertAppliedRevision(t, ctx, db, agentID, 1)

	if err := repos.AgentConfigs.UpdateAppliedRevision(
		ctx, agentID, second.Revision,
	); err != nil {
		t.Fatalf("acknowledge revision two: %v", err)
	}

	assertAppliedRevision(t, ctx, db, agentID, 2)

	got, err := repos.AgentConfigs.GetApplied(ctx, agentID)
	if err != nil {
		t.Fatalf("get applied config: %v", err)
	}

	if got.Revision != 2 {
		t.Fatalf("expected applied revision 2, got %d", got.Revision)
	}

	assertConfigName(t, got, "revision-two")
}

func TestAgentConfig_UpdateAppliedRevision_NoRegression(t *testing.T) {
	db, ctx, repos := newAgentConfigTestContext(t)
	agentID := createAgentConfigTestAgent(t, ctx, db, repos)

	for i := 1; i <= 3; i++ {
		payload := json.RawMessage(fmt.Sprintf(
			`{"name":"revision-%d"}`, i,
		))

		if _, err := repos.AgentConfigs.CreateRevision(
			ctx, agentID, payload,
		); err != nil {
			t.Fatalf("create revision %d: %v", i, err)
		}
	}

	if err := repos.AgentConfigs.UpdateAppliedRevision(ctx, agentID, 3); err != nil {
		t.Fatalf("acknowledge revision three: %v", err)
	}

	// Simulate a delayed heartbeat reporting revision one.
	if err := repos.AgentConfigs.UpdateAppliedRevision(ctx, agentID, 1); err != nil {
		t.Fatalf("process delayed heartbeat: %v", err)
	}

	assertAppliedRevision(t, ctx, db, agentID, 3)
}

func TestAgentConfig_UpdateAppliedRevision_UnpublishedRevision(t *testing.T) {
	db, ctx, repos := newAgentConfigTestContext(t)
	agentID := createAgentConfigTestAgent(t, ctx, db, repos)

	_, err := repos.AgentConfigs.CreateRevision(
		ctx,
		agentID,
		json.RawMessage(`{"name":"revision-one"}`),
	)
	if err != nil {
		t.Fatalf("create revision one: %v", err)
	}

	err = repos.AgentConfigs.UpdateAppliedRevision(ctx, agentID, 2)
	if !errors.Is(err, ErrRevisionNotPublished) {
		t.Fatalf("expected ErrRevisionNotPublished, got %v", err)
	}

	assertAppliedRevision(t, ctx, db, agentID, 0)
}

func TestAgentConfig_ConcurrentCreateRevision(t *testing.T) {
	db := openTestDB(t)

	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()

	repos, err := NewRepositories(db)
	if err != nil {
		t.Fatalf("create repositories: %v", err)
	}

	agentID := createAgentConfigTestAgent(t, ctx, db, repos)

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

			config, err := repos.AgentConfigs.CreateRevision(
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

	var snapshotCount int
	err = db.QueryRow(ctx, `
		SELECT COUNT(*)
		FROM agent_configs
		WHERE agent_id = $1
	`, agentID).Scan(&snapshotCount)
	if err != nil {
		t.Fatalf("count snapshots: %v", err)
	}

	if snapshotCount != writers {
		t.Fatalf("expected %d snapshots, got %d", writers, snapshotCount)
	}

	assertAppliedRevision(t, ctx, db, agentID, 0)
}

func TestAgentConfig_UnknownAgent(t *testing.T) {
	_, ctx, repos := newAgentConfigTestContext(t)
	unknownAgentID := uuid.New().String()

	_, err := repos.AgentConfigs.GetApplied(ctx, unknownAgentID)
	if !errors.Is(err, pgx.ErrNoRows) {
		t.Errorf("GetApplied: expected pgx.ErrNoRows, got %v", err)
	}

	_, err = repos.AgentConfigs.GetLatest(ctx, unknownAgentID)
	if !errors.Is(err, pgx.ErrNoRows) {
		t.Errorf("GetLatest: expected pgx.ErrNoRows, got %v", err)
	}

	_, err = repos.AgentConfigs.GetRevision(ctx, unknownAgentID, 1)
	if !errors.Is(err, pgx.ErrNoRows) {
		t.Errorf("GetRevision: expected pgx.ErrNoRows, got %v", err)
	}

	_, err = repos.AgentConfigs.CreateRevision(
		ctx,
		unknownAgentID,
		json.RawMessage(`{"name":"unknown-agent"}`),
	)
	if !errors.Is(err, pgx.ErrNoRows) {
		t.Errorf("CreateRevision: expected pgx.ErrNoRows, got %v", err)
	}

	err = repos.AgentConfigs.UpdateAppliedRevision(ctx, unknownAgentID, 1)
	if !errors.Is(err, pgx.ErrNoRows) {
		t.Errorf("UpdateAppliedRevision: expected pgx.ErrNoRows, got %v", err)
	}
}
