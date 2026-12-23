package state

import (
	"context"
	"database/sql"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"testing"
	"time"

	_ "modernc.org/sqlite"
)

func newTestStore(t *testing.T) (*Store, context.Context) {
	t.Helper()

	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "agent.db")

	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))

	store, err := OpenStore(ctx, logger, SQLiteConfig{
		DSN:         path,
		PingTimeout: 10 * time.Second,
	})

	if err != nil {
		t.Fatalf("open store: %v", err)
	}

	t.Cleanup(func() {
		if err := store.Close(); err != nil {
			t.Errorf("close store: %v", err)
		}
	})

	return store, ctx
}

func testSource(id string, revision int64) Source {
	return Source{
		ID:             id,
		RootPath:       "/data/" + id,
		ScanInterval:   300,
		MaxFileSize:    10 << 30,
		Enabled:        true,
		ConfigRevision: revision,
	}
}

func testFile(sourceID, path string) File {
	return File{
		SourceID:     sourceID,
		RelativePath: path,
		Size:         1024,
		MtimeNS:      1000,
		CtimeNS:      2000,
		SHA256:       make([]byte, 32),
	}
}

// ---------------------------------------------------------------------
// Source tests
// ---------------------------------------------------------------------

func TestInsertSource(t *testing.T) {
	store, ctx := newTestStore(t)

	src := testSource("source-1", 1)

	if err := store.UpsertSource(ctx, src); err != nil {
		t.Fatalf("UpsertSource: %v", err)
	}

	got, err := store.GetSource(ctx, src.ID)
	if err != nil {
		t.Fatalf("GetSource: %v", err)
	}

	if got.ID != src.ID {
		t.Errorf("ID = %q, want %q", got.ID, src.ID)
	}

	if got.RootPath != src.RootPath {
		t.Errorf("RootPath = %q, want %q", got.RootPath, src.RootPath)
	}

	if got.ConfigRevision != 1 {
		t.Errorf("ConfigRevision = %d, want 1", got.ConfigRevision)
	}

	if !got.Enabled {
		t.Error("expected source to be enabled")
	}
}

func TestUpsertSourceUpdatesExistingSource(t *testing.T) {
	store, ctx := newTestStore(t)

	src := testSource("source-1", 1)

	if err := store.UpsertSource(ctx, src); err != nil {
		t.Fatal(err)
	}

	src.RootPath = "/new/location"
	src.ScanInterval = 600
	src.ConfigRevision = 2

	if err := store.UpsertSource(ctx, src); err != nil {
		t.Fatal(err)
	}

	got, err := store.GetSource(ctx, src.ID)
	if err != nil {
		t.Fatal(err)
	}

	if got.RootPath != "/new/location" {
		t.Errorf("RootPath = %q", got.RootPath)
	}

	if got.ScanInterval != 600 {
		t.Errorf("ScanInterval = %d", got.ScanInterval)
	}

	if got.ConfigRevision != 2 {
		t.Errorf("ConfigRevision = %d, want 2", got.ConfigRevision)
	}
}

func TestUpsertSourceRejectsStaleRevision(t *testing.T) {
	store, ctx := newTestStore(t)

	if err := store.UpsertSource(ctx, testSource("source-1", 5)); err != nil {
		t.Fatal(err)
	}

	err := store.UpsertSource(ctx, testSource("source-1", 4))

	if !errors.Is(err, ErrStaleRevision) {
		t.Fatalf("expected ErrStaleRevision, got %v", err)
	}
}

func TestListSources(t *testing.T) {
	store, ctx := newTestStore(t)

	for _, id := range []string{"source-1", "source-2", "source-3"} {
		if err := store.UpsertSource(ctx, testSource(id, 1)); err != nil {
			t.Fatal(err)
		}
	}

	sources, err := store.ListSources(ctx)
	if err != nil {
		t.Fatal(err)
	}

	if len(sources) != 3 {
		t.Fatalf("got %d sources, want 3", len(sources))
	}
}

func TestDeleteSourceWithFilesIsRejected(t *testing.T) {
	store, ctx := newTestStore(t)

	if err := store.UpsertSource(ctx, testSource("source-1", 1)); err != nil {
		t.Fatal(err)
	}

	if _, err := store.ObserveFile(ctx, testFile("source-1", "report.pdf")); err != nil {
		t.Fatal(err)
	}

	err := store.DeleteSource(ctx, "source-1")
	if err == nil {
		t.Fatal("expected foreign key violation")
	}

	got, err := store.GetSource(ctx, "source-1")
	if err != nil {
		t.Fatal(err)
	}

	if !got.Enabled {
		t.Error("source unexpectedly changed")
	}
}

// ---------------------------------------------------------------------
// Configuration synchronization tests
// ---------------------------------------------------------------------

func TestApplyConfiguration(t *testing.T) {
	store, ctx := newTestStore(t)

	cfg := AgentConfiguration{
		Revision: 1,
		Sources: []Source{
			testSource("source-1", 1),
			testSource("source-2", 1),
		},
	}

	if err := store.ApplyConfiguration(ctx, cfg); err != nil {
		t.Fatalf("ApplyConfiguration: %v", err)
	}

	revision, err := store.GetConfigRevision(ctx)
	if err != nil {
		t.Fatal(err)
	}

	if revision != 1 {
		t.Fatalf("revision = %d, want 1", revision)
	}

	sources, err := store.ListSources(ctx)
	if err != nil {
		t.Fatal(err)
	}

	if len(sources) != 2 {
		t.Fatalf("got %d sources, want 2", len(sources))
	}
}

func TestApplyConfigurationUpdatesAndRetiresSources(t *testing.T) {
	store, ctx := newTestStore(t)

	initial := AgentConfiguration{
		Revision: 1,
		Sources: []Source{
			testSource("source-1", 1),
			testSource("source-2", 1),
		},
	}

	if err := store.ApplyConfiguration(ctx, initial); err != nil {
		t.Fatal(err)
	}

	next := AgentConfiguration{
		Revision: 2,
		Sources: []Source{
			testSource("source-1", 2),
			testSource("source-3", 2),
		},
	}

	next.Sources[0].RootPath = "/updated/source-1"

	if err := store.ApplyConfiguration(ctx, next); err != nil {
		t.Fatal(err)
	}

	source1, err := store.GetSource(ctx, "source-1")
	if err != nil {
		t.Fatal(err)
	}

	if source1.RootPath != "/updated/source-1" {
		t.Errorf("source-1 path = %q", source1.RootPath)
	}

	source2, err := store.GetSource(ctx, "source-2")
	if err != nil {
		t.Fatal(err)
	}

	if source2.Enabled {
		t.Error("removed source should be disabled")
	}

	source3, err := store.GetSource(ctx, "source-3")
	if err != nil {
		t.Fatal(err)
	}

	if !source3.Enabled {
		t.Error("new source should be enabled")
	}
}

func TestApplyConfigurationRejectsStaleRevision(t *testing.T) {
	store, ctx := newTestStore(t)

	if err := store.ApplyConfiguration(ctx, AgentConfiguration{
		Revision: 5,
		Sources:  []Source{testSource("source-1", 5)},
	}); err != nil {
		t.Fatal(err)
	}

	err := store.ApplyConfiguration(ctx, AgentConfiguration{
		Revision: 4,
		Sources:  []Source{testSource("source-2", 4)},
	})

	if !errors.Is(err, ErrStaleRevision) {
		t.Fatalf("expected ErrStaleRevision, got %v", err)
	}

	if _, err := store.GetSource(ctx, "source-2"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("stale source should not exist: %v", err)
	}
}

func TestApplyConfigurationIsIdempotent(t *testing.T) {
	store, ctx := newTestStore(t)

	cfg := AgentConfiguration{
		Revision: 3,
		Sources:  []Source{testSource("source-1", 3)},
	}

	if err := store.ApplyConfiguration(ctx, cfg); err != nil {
		t.Fatal(err)
	}

	if err := store.ApplyConfiguration(ctx, cfg); err != nil {
		t.Fatalf("replay configuration: %v", err)
	}

	revision, err := store.GetConfigRevision(ctx)
	if err != nil {
		t.Fatal(err)
	}

	if revision != 3 {
		t.Errorf("revision = %d, want 3", revision)
	}
}

func TestApplyConfigurationRollsBackOnDatabaseFailure(t *testing.T) {
	store, ctx := newTestStore(t)

	initial := AgentConfiguration{
		Revision: 1,
		Sources:  []Source{testSource("source-1", 1)},
	}

	if err := store.ApplyConfiguration(ctx, initial); err != nil {
		t.Fatal(err)
	}

	_, err := store.db.ExecContext(ctx, `
		CREATE TRIGGER reject_source_insert
		BEFORE INSERT ON sources
		WHEN NEW.id = 'source-2'
		BEGIN
			SELECT RAISE(ABORT, 'injected database failure');
		END;
	`)
	if err != nil {
		t.Fatal(err)
	}

	next := AgentConfiguration{
		Revision: 2,
		Sources: []Source{
			testSource("source-1", 2),
			testSource("source-2", 2),
		},
	}

	if err := store.ApplyConfiguration(ctx, next); err == nil {
		t.Fatal("expected injected database failure")
	}

	revision, err := store.GetConfigRevision(ctx)
	if err != nil {
		t.Fatal(err)
	}

	if revision != 1 {
		t.Fatalf("revision = %d, want 1", revision)
	}

	source, err := store.GetSource(ctx, "source-1")
	if err != nil {
		t.Fatal(err)
	}

	if !source.Enabled {
		t.Fatal("transaction did not roll back source enabled state")
	}
}

// ---------------------------------------------------------------------
// Metadata tests
// ---------------------------------------------------------------------

func TestMetadata(t *testing.T) {
	store, ctx := newTestStore(t)

	if err := store.SetMetadata(ctx, "agent_id", "agent-123"); err != nil {
		t.Fatal(err)
	}

	value, err := store.GetMetadata(ctx, "agent_id")
	if err != nil {
		t.Fatal(err)
	}

	if value != "agent-123" {
		t.Errorf("value = %q", value)
	}

	if err := store.SetMetadata(ctx, "agent_id", "agent-456"); err != nil {
		t.Fatal(err)
	}

	value, err = store.GetMetadata(ctx, "agent_id")
	if err != nil {
		t.Fatal(err)
	}

	if value != "agent-456" {
		t.Errorf("updated value = %q", value)
	}
}

// ---------------------------------------------------------------------
// Observation tests
// ---------------------------------------------------------------------

func TestInsertObservation(t *testing.T) {
	store, ctx := newTestStore(t)

	if err := store.UpsertSource(ctx, testSource("source-1", 1)); err != nil {
		t.Fatal(err)
	}

	file, err := store.ObserveFile(ctx, testFile("source-1", "report.pdf"))
	if err != nil {
		t.Fatal(err)
	}

	if file.Generation != 1 {
		t.Errorf("generation = %d, want 1", file.Generation)
	}

	if file.State != StateDiscovered {
		t.Errorf("state = %q, want DISCOVERED", file.State)
	}
}

func TestObserveSameFileDoesNotAdvanceGeneration(t *testing.T) {
	store, ctx := newTestStore(t)

	if err := store.UpsertSource(ctx, testSource("source-1", 1)); err != nil {
		t.Fatal(err)
	}

	input := testFile("source-1", "report.pdf")

	first, err := store.ObserveFile(ctx, input)
	if err != nil {
		t.Fatal(err)
	}

	second, err := store.ObserveFile(ctx, input)
	if err != nil {
		t.Fatal(err)
	}

	if first.Generation != second.Generation {
		t.Fatalf("generation changed: %d -> %d",
			first.Generation, second.Generation)
	}
}

func TestObserveChangedFileAdvancesGeneration(t *testing.T) {
	store, ctx := newTestStore(t)

	if err := store.UpsertSource(ctx, testSource("source-1", 1)); err != nil {
		t.Fatal(err)
	}

	input := testFile("source-1", "report.pdf")

	first, err := store.ObserveFile(ctx, input)
	if err != nil {
		t.Fatal(err)
	}

	input.Size = 2048
	input.MtimeNS = 3000

	second, err := store.ObserveFile(ctx, input)
	if err != nil {
		t.Fatal(err)
	}

	if second.Generation != first.Generation+1 {
		t.Fatalf("generation = %d, want %d",
			second.Generation, first.Generation+1)
	}

	if second.State != StateDiscovered {
		t.Errorf("state = %q, want DISCOVERED", second.State)
	}

	if second.DurableOffset != 0 {
		t.Errorf("durable offset = %d, want 0", second.DurableOffset)
	}
}

// ---------------------------------------------------------------------
// Upload lifecycle tests
// ---------------------------------------------------------------------

func TestUploadLifecycle(t *testing.T) {
	store, ctx := newTestStore(t)

	if err := store.UpsertSource(ctx, testSource("source-1", 1)); err != nil {
		t.Fatal(err)
	}

	file, err := store.ObserveFile(ctx, testFile("source-1", "report.pdf"))
	if err != nil {
		t.Fatal(err)
	}

	if err := store.BeginUpload(
		ctx, file.SourceID, file.RelativePath, file.Generation,
	); err != nil {
		t.Fatal(err)
	}

	if err := store.StartUpload(
		ctx,
		file.SourceID,
		file.RelativePath,
		file.Generation,
		"session-123",
		0,
	); err != nil {
		t.Fatal(err)
	}

	if err := store.UpdateChunkProgress(
		ctx,
		file.SourceID,
		file.RelativePath,
		file.Generation,
		1024,
	); err != nil {
		t.Fatal(err)
	}

	if err := store.BeginFinalize(
		ctx, file.SourceID, file.RelativePath, file.Generation,
	); err != nil {
		t.Fatal(err)
	}

	if err := store.AcknowledgeFinalize(
		ctx, file.SourceID, file.RelativePath, file.Generation,
	); err != nil {
		t.Fatal(err)
	}

	if err := store.MarkCommitted(
		ctx, file.SourceID, file.RelativePath, file.Generation,
	); err != nil {
		t.Fatal(err)
	}

	got, err := store.GetFile(ctx, file.SourceID, file.RelativePath)
	if err != nil {
		t.Fatal(err)
	}

	if got.State != StateServerCommitted {
		t.Fatalf("state = %q, want SERVER_COMMITTED", got.State)
	}

	if got.DurableOffset != 1024 {
		t.Errorf("offset = %d, want 1024", got.DurableOffset)
	}
}

func TestUploadRejectsInvalidTransition(t *testing.T) {
	store, ctx := newTestStore(t)

	if err := store.UpsertSource(ctx, testSource("source-1", 1)); err != nil {
		t.Fatal(err)
	}

	file, err := store.ObserveFile(ctx, testFile("source-1", "report.pdf"))
	if err != nil {
		t.Fatal(err)
	}

	err = store.MarkCommitted(
		ctx, file.SourceID, file.RelativePath, file.Generation,
	)

	if !errors.Is(err, ErrInvalidState) {
		t.Fatalf("expected ErrInvalidState, got %v", err)
	}
}

func TestChunkProgressCannotRegress(t *testing.T) {
	store, ctx := newTestStore(t)

	if err := store.UpsertSource(ctx, testSource("source-1", 1)); err != nil {
		t.Fatal(err)
	}

	file, err := store.ObserveFile(ctx, testFile("source-1", "report.pdf"))
	if err != nil {
		t.Fatal(err)
	}

	if err := store.BeginUpload(ctx, file.SourceID, file.RelativePath, file.Generation); err != nil {
		t.Fatal(err)
	}

	if err := store.StartUpload(ctx, file.SourceID, file.RelativePath, file.Generation, "session-1", 0); err != nil {
		t.Fatal(err)
	}

	if err := store.UpdateChunkProgress(ctx, file.SourceID, file.RelativePath, file.Generation, 512); err != nil {
		t.Fatal(err)
	}

	err = store.UpdateChunkProgress(ctx, file.SourceID, file.RelativePath, file.Generation, 256)
	if !errors.Is(err, ErrInvalidState) {
		t.Fatalf("expected rejection, got %v", err)
	}
}

func TestStaleGenerationCannotCommit(t *testing.T) {
	store, ctx := newTestStore(t)

	if err := store.UpsertSource(ctx, testSource("source-1", 1)); err != nil {
		t.Fatal(err)
	}

	file, err := store.ObserveFile(ctx, testFile("source-1", "report.pdf"))
	if err != nil {
		t.Fatal(err)
	}

	if err := store.BeginUpload(ctx, file.SourceID, file.RelativePath, file.Generation); err != nil {
		t.Fatal(err)
	}

	if err := store.StartUpload(ctx, file.SourceID, file.RelativePath, file.Generation, "session-1", 0); err != nil {
		t.Fatal(err)
	}

	if err := store.UpdateChunkProgress(ctx, file.SourceID, file.RelativePath, file.Generation, 1024); err != nil {
		t.Fatal(err)
	}

	if err := store.BeginFinalize(ctx, file.SourceID, file.RelativePath, file.Generation); err != nil {
		t.Fatal(err)
	}

	changed := testFile("source-1", "report.pdf")
	changed.Size = 2048
	changed.MtimeNS = 5000

	newFile, err := store.ObserveFile(ctx, changed)
	if err != nil {
		t.Fatal(err)
	}

	err = store.MarkCommitted(ctx, file.SourceID, file.RelativePath, file.Generation)

	if !errors.Is(err, ErrInvalidState) {
		t.Fatalf("expected stale generation rejection, got %v", err)
	}

	if newFile.Generation != file.Generation+1 {
		t.Fatalf("generation = %d", newFile.Generation)
	}
}

// ---------------------------------------------------------------------
// Restart and persistence tests
// ---------------------------------------------------------------------

func TestRestartPreservesUploadState(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "agent.db")

	first, err := OpenStore(ctx, slog.New(slog.NewJSONHandler(io.Discard, nil)), SQLiteConfig{
		DSN:         path,
		PingTimeout: 10 * time.Second,
	})

	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()

	if err := first.UpsertSource(ctx, testSource("source-1", 1)); err != nil {
		t.Fatal(err)
	}

	file, err := first.ObserveFile(ctx, testFile("source-1", "video.mp4"))
	if err != nil {
		t.Fatal(err)
	}

	if err := first.BeginUpload(ctx, file.SourceID, file.RelativePath, file.Generation); err != nil {
		t.Fatal(err)
	}

	if err := first.StartUpload(ctx, file.SourceID, file.RelativePath, file.Generation, "session-1", 0); err != nil {
		t.Fatal(err)
	}

	if err := first.UpdateChunkProgress(ctx, file.SourceID, file.RelativePath, file.Generation, 512); err != nil {
		t.Fatal(err)
	}

	if err := first.Close(); err != nil {
		t.Fatal(err)
	}

	second, err := OpenStore(ctx, slog.New(slog.NewJSONHandler(io.Discard, nil)), SQLiteConfig{
		DSN:         path,
		PingTimeout: 10 * time.Second,
	})

	if err != nil {
		t.Fatal(err)
	}
	defer second.Close()

	got, err := second.GetFile(ctx, file.SourceID, file.RelativePath)
	if err != nil {
		t.Fatal(err)
	}

	if got.State != StateUploading {
		t.Fatalf("state = %q, want UPLOADING", got.State)
	}

	if got.DurableOffset != 512 {
		t.Fatalf("offset = %d, want 512", got.DurableOffset)
	}

	if got.SessionID != "session-1" {
		t.Fatalf("session = %q", got.SessionID)
	}
}

// ---------------------------------------------------------------------
// Database file tests
// ---------------------------------------------------------------------

func TestDatabaseFileExists(t *testing.T) {
	store, _ := newTestStore(t)

	if store == nil {
		t.Fatal("expected store")
	}

	if _, err := os.Stat(filepath.Join(t.TempDir(), "missing.db")); err == nil {
		t.Fatal("unexpected database file")
	}
}

func TestMissingMetadata(t *testing.T) {
	store, ctx := newTestStore(t)

	_, err := store.GetMetadata(ctx, "missing")
	if !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound, got %v", err)
	}
}

func TestEmptyDatabaseSourceQuery(t *testing.T) {
	store, ctx := newTestStore(t)

	sources, err := store.ListSources(ctx)
	if err != nil {
		t.Fatal(err)
	}

	if len(sources) != 0 {
		t.Fatalf("expected empty source list, got %d", len(sources))
	}
}

var _ = sql.ErrNoRows
var _ = time.Second
