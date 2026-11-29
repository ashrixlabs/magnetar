package repository

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"log/slog"
	"os"
	"time"

	// "fmt"
	"testing"
	"uuid"

	"github.com/ashrixlabs/magnetar/internal/database"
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

func TestRepositoriesIntegration(t *testing.T) {
	db := openTestDB(t)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	repos, err := NewRepositories(db)
	if err != nil {
		t.Fatal(err)
	}

	agentID := uuid.New()
	sourceID := uuid.New()
	sessionID := uuid.New()
	versionID := uuid.New()

	sum := sha256.Sum256([]byte(uuid.New().String()))
	// hash := hex.EncodeToString(sum[:])

	content := []byte("magnetar integration test content")
	digest := sha256.Sum256(content)
	storageKey := "sha256/" + hex.EncodeToString(digest[:])

	t.Cleanup(func() {
		_, _ = db.Exec(ctx,
			`DELETE FROM ingested_versions WHERE source_id = $1`,
			sourceID,
		)
		_, _ = db.Exec(ctx,
			`DELETE FROM upload_sessions WHERE source_id = $1`,
			sourceID,
		)
		_, _ = db.Exec(ctx,
			`DELETE FROM sources WHERE id = $1`,
			sourceID,
		)
		_, _ = db.Exec(ctx,
			`DELETE FROM content_objects WHERE sha256 = $1`,
			digest[:],
		)
		_, _ = db.Exec(ctx,
			`DELETE FROM agents WHERE id = $1`,
			agentID,
		)
	})

	
	// Agent persistence.
	err = repos.Agents.Create(ctx, CreateAgentParams{
		ID:             agentID.String(),
		Name:           "integration-agent",
	}, sum[:])

	if err != nil {
		t.Fatalf("create agent: %v", err)
	}

	agent, err := repos.Agents.GetByCredentialHash(ctx, sum[:])
	if err != nil {
		t.Fatalf("get agent by verifier: %v", err)
	}
	if agent.ID != agentID.String() {
		t.Fatalf("unexpected agent ID: %s", agent.ID)
	}

	// Source persistence.
	err = repos.Sources.Create(ctx, CreateSourceParams{
		ID:            sourceID.String(),
		AgentID:       agentID.String(),
		Name:          "documents",
		RootPathLabel: "/srv/documents",
	})
	if err != nil {
		t.Fatalf("create source: %v", err)
	}

	sources, err := repos.Sources.ListByAgent(ctx, agentID.String())
	if err != nil {
		t.Fatalf("list sources: %v", err)
	}
	if len(sources) != 1 || sources[0].ID != sourceID.String() {
		t.Fatalf("unexpected sources: %+v", sources)
	}

	// Upload session creation and idempotent resume.
	params := CreateUploadSessionParams{
		ID:                    sessionID.String(),
		AgentID:               agentID.String(),
		SourceID:              sourceID.String(),
		RelativePath:          "reports/report.txt",
		ObservationGeneration: 1,
		ExpectedSize:          int64(len(content)),
		ExpectedSHA256:        digest[:],
		StagingKey:            "staging/" + sessionID.String(),
		ExpiresAt:             time.Now().Add(time.Hour),
	}

	session, err := repos.UploadSessions.CreateOrGet(ctx, params)
	if err != nil {
		t.Fatalf("create upload session: %v", err)
	}
	if session.DurableOffset != 0 {
		t.Fatalf("expected initial offset 0, got %d", session.DurableOffset)
	}

	resumed, err := repos.UploadSessions.CreateOrGet(ctx, params)
	if err != nil {
		t.Fatalf("resume upload session: %v", err)
	}
	if resumed.ID != sessionID.String() {
		t.Fatalf("expected session %s, got %s", sessionID, resumed.ID)
	}

	// Durable offset compare-and-swap and exact retry.
	offsetParams := AdvanceUploadOffsetParams{
		SessionID:      sessionID.String(),
		ExpectedOffset: 0,
		NewOffset:      5,
	}
	if err := repos.UploadSessions.AdvanceDurableOffset(ctx, offsetParams); err != nil {
		t.Fatalf("advance offset: %v", err)
	}
	if err := repos.UploadSessions.AdvanceDurableOffset(ctx, offsetParams); err != nil {
		t.Fatalf("retry offset update: %v", err)
	}

	updated, err := repos.UploadSessions.GetByID(ctx, sessionID.String())
	if err != nil {
		t.Fatalf("get updated session: %v", err)
	}
	if updated.DurableOffset != 5 {
		t.Fatalf("expected offset 5, got %d", updated.DurableOffset)
	}

	err = repos.UploadSessions.AdvanceDurableOffset(ctx,
		AdvanceUploadOffsetParams{
			SessionID:      sessionID.String(),
			ExpectedOffset: 0,
			NewOffset:      10,
		},
	)
	if !errors.Is(err, ErrConflict) {
		t.Fatalf("expected offset conflict, got %v", err)
	}

	// Version commit and idempotency.
	commit := CommitVersionParams{
		ID:                    versionID.String(),
		SourceID:              sourceID.String(),
		RelativePath:          "reports/report.txt",
		ObservationGeneration: 2,
		ContentSHA256:         digest[:],
		SizeBytes:             int64(len(content)),
		ObjectKey:             storageKey,
	}
	if err := repos.Versions.Commit(ctx, commit); err != nil {
		t.Fatalf("commit version: %v", err)
	}

	// Repeating the exact commit must be harmless.
	if err := repos.Versions.Commit(ctx, commit); err != nil {
		t.Fatalf("retry version commit: %v", err)
	}

	latest, err := repos.Versions.GetLatest(
		ctx, sourceID.String(), "reports/report.txt",
	)
	if err != nil {
		t.Fatalf("get latest version: %v", err)
	}
	if latest.ObservationGeneration != 2 {
		t.Fatalf("expected generation 2, got %d",
			latest.ObservationGeneration)
	}

	// A late older observation must not become the committed latest.
	stale := commit
	stale.ID = uuid.New().String()
	stale.ObservationGeneration = 1

	err = repos.Versions.Commit(ctx, stale)
	if !errors.Is(err, ErrConflict) {
		t.Fatalf("expected stale generation conflict, got %v", err)
	}

	object, err := repos.ContentObjects.GetBySHA256(ctx, digest[:])
	if err != nil {
		t.Fatalf("get content object: %v", err)
	}
	if object.ObjectKey != storageKey {
		t.Fatalf("unexpected storage key: %s", object.ObjectKey)
	}
}
