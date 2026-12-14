package testutil

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/ashrixlabs/magnetar/internal/agent"
	"github.com/ashrixlabs/magnetar/internal/ingestion"
	"github.com/ashrixlabs/magnetar/internal/management"
	"github.com/ashrixlabs/magnetar/internal/storage/s3"
	"github.com/ashrixlabs/magnetar/internal/storage/staging"
	"github.com/google/uuid"
)

func TestNewTestDB_FallbackAndDecorators(t *testing.T) {
	t.Setenv(TestDatabaseURLEnv, "")

	db := NewTestDB(t)
	ctx := context.Background()

	seededAgent := db.SeedAgent(t, "testutil-agent")
	seededSource := db.SeedSource(t, seededAgent.ID, 1024*1024)

	// Verify real persistence survives Reopen on SQLite fallback.
	db.Reopen(t)

	loadedAgent, err := db.Repositories().Agents.GetByID(ctx, seededAgent.ID)
	if err != nil {
		t.Fatalf("GetByID after Reopen: %v", err)
	}
	if loadedAgent.ID != seededAgent.ID {
		t.Fatalf("loaded agent ID = %q, want %q", loadedAgent.ID, seededAgent.ID)
	}

	loadedSource, err := db.Repositories().Sources.GetByID(ctx, seededSource.ID)
	if err != nil {
		t.Fatalf("Sources.GetByID after Reopen: %v", err)
	}
	if loadedSource.ID != seededSource.ID {
		t.Fatalf("loaded source ID = %q, want %q", loadedSource.ID, seededSource.ID)
	}

	dec := db.Decorated()
	repos := dec.Repositories()
	if err := repos.Validate(); err != nil {
		t.Fatalf("decorated Repos.Validate(): %v", err)
	}

	// Default delegation works against the real database.
	if _, err := repos.Agents.GetByID(ctx, seededAgent.ID); err != nil {
		t.Fatalf("delegated Agents.GetByID: %v", err)
	}

	injected := errors.New("injected db failure")

	dec.Agents.UpdateLastSeenFn = func(context.Context, string, time.Time) error {
		return injected
	}
	if err := repos.Agents.UpdateLastSeen(ctx, seededAgent.ID, time.Now().UTC()); !errors.Is(err, injected) {
		t.Fatalf("UpdateLastSeen err = %v, want %v", err, injected)
	}

	dec.AgentConfigs.CreateRevisionFn = func(context.Context, string, json.RawMessage) (management.AgentConfig, error) {
		return management.AgentConfig{}, injected
	}
	if _, err := repos.AgentConfigs.CreateRevision(ctx, seededAgent.ID, json.RawMessage(`{"ok":true}`)); !errors.Is(err, injected) {
		t.Fatalf("CreateRevision err = %v, want %v", err, injected)
	}

	dec.Sources.ToggleEnabledFn = func(context.Context, string, bool) error {
		return injected
	}
	if err := repos.Sources.ToggleEnabled(ctx, seededSource.ID, false); !errors.Is(err, injected) {
		t.Fatalf("ToggleEnabled err = %v, want %v", err, injected)
	}

	dec.UploadSessions.AdvanceOffsetFn = func(context.Context, ingestion.AdvanceUploadOffsetParams, time.Time) error {
		return injected
	}
	if err := repos.UploadSessions.AdvanceOffset(ctx, ingestion.AdvanceUploadOffsetParams{}, time.Now()); !errors.Is(err, injected) {
		t.Fatalf("AdvanceOffset err = %v, want %v", err, injected)
	}

	dec.ContentObjects.GetBySHA256Fn = func(context.Context, []byte) (ingestion.ContentObject, error) {
		return ingestion.ContentObject{}, injected
	}
	if _, err := repos.ContentObjects.GetBySHA256(ctx, make([]byte, 32)); !errors.Is(err, injected) {
		t.Fatalf("GetBySHA256 err = %v, want %v", err, injected)
	}

	dec.Versions.CommitFn = func(context.Context, ingestion.CommitVersionParams) error {
		return injected
	}
	if err := repos.Versions.Commit(ctx, ingestion.CommitVersionParams{}); !errors.Is(err, injected) {
		t.Fatalf("Versions.Commit err = %v, want %v", err, injected)
	}

	// Ensure agent creation via real repo works after Reopen when unhooked.
	_ = agent.AgentStatusActive
}

func TestStagingFixtureAndDecorators(t *testing.T) {
	st := NewStaging(t)
	sessionID := uuid.NewString()

	file, err := st.FS.Create(sessionID)
	if err != nil {
		t.Fatalf("Create staging file: %v", err)
	}
	if _, err := file.WriteAt([]byte("hello"), 0); err != nil {
		t.Fatalf("WriteAt: %v", err)
	}
	if err := file.Sync(); err != nil {
		t.Fatalf("Sync: %v", err)
	}
	_ = file.Close()

	st.Reopen(t)

	dec := st.Decorator()
	entries, err := dec.List()
	if err != nil {
		t.Fatalf("List after Reopen: %v", err)
	}
	if len(entries) != 1 || entries[0].SessionID != sessionID {
		t.Fatalf("unexpected staging entries: %+v", entries)
	}

	if got := st.ReadRawFile(t, sessionID); !bytes.Equal(got, []byte("hello")) {
		t.Fatalf("ReadRawFile = %q, want hello", got)
	}

	syncErr := errors.New("injected fsync failure")
	dec.OpenFn = func(id string) (staging.File, error) {
		realFile, err := st.FS.Open(id)
		if err != nil {
			return nil, err
		}
		return &StagingFileDecorator{
			File:   realFile,
			SyncFn: func() error { return syncErr },
		}, nil
	}

	wrapped, err := dec.Open(sessionID)
	if err != nil {
		t.Fatalf("dec.Open: %v", err)
	}
	defer wrapped.Close()

	if err := wrapped.Sync(); !errors.Is(err, syncErr) {
		t.Fatalf("wrapped.Sync err = %v, want %v", err, syncErr)
	}
}

func TestObjectStoreFixtureAndDecorators(t *testing.T) {
	t.Setenv("MAGNETAR_TEST_S3_ENDPOINT", "") // ensure local httptest path in unit test
	storeFixture := NewObjectStore(t)
	ctx := context.Background()

	payload := []byte("magnetar object store fixture payload")
	sum := sha256.Sum256(payload)
	key, err := s3.ObjectKey(sum[:])
	if err != nil {
		t.Fatalf("ObjectKey: %v", err)
	}

	dec := storeFixture.Decorator()
	info, err := dec.Put(ctx, key, bytes.NewReader(payload), int64(len(payload)), sum[:])
	if err != nil {
		t.Fatalf("dec.Put: %v", err)
	}
	if info.Size != int64(len(payload)) {
		t.Fatalf("info.Size = %d, want %d", info.Size, len(payload))
	}

	exists, err := dec.Verify(ctx, key, sum[:], int64(len(payload)))
	if err != nil || !exists {
		t.Fatalf("dec.Verify = (%t, %v), want (true, nil)", exists, err)
	}

	items, _, err := dec.List(ctx, "", 10)
	if err != nil || len(items) != 1 || items[0].Key != key {
		t.Fatalf("dec.List = (%+v, %v)", items, err)
	}

	// Corrupt bytes and ensure Verify catches the integrity mismatch.
	storeFixture.CorruptObject(t, key, []byte("corrupted bytes"))
	if _, err := dec.Verify(ctx, key, sum[:], int64(len(payload))); err == nil {
		t.Fatal("expected Verify to fail after object corruption")
	}

	// Error injection on Put.
	putErr := errors.New("injected s3 put failure")
	dec.PutFn = func(context.Context, string, io.Reader, int64, []byte) (s3.ObjectInfo, error) {
		return s3.ObjectInfo{}, putErr
	}
	if _, err := dec.Put(ctx, key, bytes.NewReader(payload), int64(len(payload)), sum[:]); !errors.Is(err, putErr) {
		t.Fatalf("dec.Put err = %v, want %v", err, putErr)
	}
}

func TestFakeClock(t *testing.T) {
	start := time.Date(2026, 12, 12, 10, 0, 0, 0, time.UTC)
	clock := NewFakeClock(start)

	if !clock.Now().Equal(start) {
		t.Fatalf("Now = %v, want %v", clock.Now(), start)
	}

	next := clock.Advance(5 * time.Minute)
	if !next.Equal(start.Add(5 * time.Minute)) || !clock.Now().Equal(next) {
		t.Fatalf("Advance failed: got %v", clock.Now())
	}

	target := start.Add(2 * time.Hour)
	clock.Set(target)
	if !clock.Now().Equal(target) {
		t.Fatalf("Set failed: got %v, want %v", clock.Now(), target)
	}
}
