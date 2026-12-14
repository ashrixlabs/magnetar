package uploadrecovery

import (
	"context"
	"crypto/sha256"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/ashrixlabs/magnetar/internal/ingestion"
	"github.com/ashrixlabs/magnetar/internal/storage/s3"
	"github.com/ashrixlabs/magnetar/internal/storage/staging"
	"github.com/ashrixlabs/magnetar/internal/testutil"
	"github.com/google/uuid"
)

type recoveryFixture struct {
	db         testutil.TestDB
	staging    *testutil.Staging
	storage    *testutil.StagingDecorator
	decorated  *testutil.DecoratedRepositories
	service    *UploadRecovery
	agentID    string
	sourceID   string
	resetErr   error
	resetCalls int
}

func newRecoveryFixture(t *testing.T) *recoveryFixture {
	t.Helper()

	db := testutil.NewTestDB(t)
	agent := db.SeedAgent(t, "upload-recovery-agent")
	source := db.SeedSource(t, agent.ID, 1<<30)
	stagingFixture := testutil.NewStaging(t)
	fixture := &recoveryFixture{
		db:        db,
		staging:   stagingFixture,
		storage:   stagingFixture.Decorator(),
		decorated: db.Decorated(),
		agentID:   agent.ID,
		sourceID:  source.ID,
	}
	fixture.decorated.UploadSessions.ListActiveUploadForRecoveryFn = fixture.listActiveUploads
	fixture.decorated.UploadSessions.ResetOffsetForRecoveryFn = func(
		ctx context.Context,
		sessionID string,
		expectedOffset int64,
		now time.Time,
	) error {
		fixture.resetCalls++
		if fixture.resetErr != nil {
			return fixture.resetErr
		}
		return db.Repositories().UploadSessions.ResetOffsetForRecovery(ctx, sessionID, expectedOffset, now)
	}
	fixture.service = NewUploadRecovery(
		fixture.decorated.Repositories().UploadSessions,
		fixture.storage,
	)
	return fixture
}

func (f *recoveryFixture) listActiveUploads(ctx context.Context) ([]ingestion.RecoverableUpload, error) {
	sessions, err := f.db.Repositories().UploadSessions.ListActiveUploadForRecovery(ctx)
	if err != nil {
		return nil, err
	}

	owned := make([]ingestion.RecoverableUpload, 0, len(sessions))
	for _, session := range sessions {
		if session.AgentID == f.agentID {
			owned = append(owned, session)
		}
	}
	return owned, nil
}

func (f *recoveryFixture) newUpload(
	t *testing.T,
	name, relativePath string,
	generation int64,
	content []byte,
	expectedSize, durableOffset int64,
	createFile bool,
	ttl time.Duration,
) ingestion.UploadSession {
	t.Helper()

	ctx := context.Background()
	now := time.Now().UTC()
	hash := sha256.Sum256(content)
	created, err := f.db.Repositories().UploadSessions.InitUpload(
		ctx,
		ingestion.InitUploadRequest{
			AgentID:               f.agentID,
			SourceID:              f.sourceID,
			RelativePath:          relativePath,
			ObservationGeneration: generation,
			ExpectedSize:          expectedSize,
			ExpectedSHA256:        hash[:],
		},
		now,
		ttl,
	)
	if err != nil {
		t.Fatalf("initialize recovery upload %q: %v", name, err)
	}
	if created.Disposition != ingestion.InitUploadNewSession || created.Session == nil {
		t.Fatalf("initialize recovery upload %q returned %+v, want a new session", name, created)
	}

	if durableOffset > 0 {
		if err := f.db.Repositories().UploadSessions.AdvanceOffset(
			ctx,
			ingestion.AdvanceUploadOffsetParams{
				AgentID:        f.agentID,
				SessionID:      created.Session.ID,
				ExpectedOffset: 0,
				NewOffset:      durableOffset,
			},
			now,
		); err != nil {
			t.Fatalf("set durable offset for %q: %v", name, err)
		}
	}

	if createFile {
		file, err := f.staging.FS.Create(created.Session.ID)
		if err != nil {
			t.Fatalf("create staging file for %q: %v", name, err)
		}
		if len(content) > 0 {
			written, writeErr := file.WriteAt(content, 0)
			if writeErr != nil {
				_ = file.Close()
				t.Fatalf("write staging file for %q: %v", name, writeErr)
			}
			if written != len(content) {
				_ = file.Close()
				t.Fatalf("write staging file for %q: wrote %d bytes, want %d", name, written, len(content))
			}
		}
		if err := file.Sync(); err != nil {
			_ = file.Close()
			t.Fatalf("sync staging file for %q: %v", name, err)
		}
		if err := file.Close(); err != nil {
			t.Fatalf("close staging file for %q: %v", name, err)
		}
	}

	session, err := f.db.Repositories().UploadSessions.GetForUpload(ctx, ingestion.GetUploadSessionParams{
		AgentID:   f.agentID,
		SessionID: created.Session.ID,
	})
	if err != nil {
		t.Fatalf("load recovery upload %q: %v", name, err)
	}
	return session
}

func (f *recoveryFixture) markStaged(t *testing.T, session ingestion.UploadSession) {
	t.Helper()
	if err := f.db.Repositories().UploadSessions.MarkStaged(
		context.Background(),
		ingestion.MarkUploadStagedParams{
			AgentID:        session.AgentID,
			SessionID:      session.ID,
			ExpectedSHA256: session.ExpectedSHA256,
		},
		time.Now().UTC(),
	); err != nil {
		t.Fatalf("mark session %s staged: %v", session.ID, err)
	}
}

func (f *recoveryFixture) markRejected(t *testing.T, session ingestion.UploadSession) {
	t.Helper()
	if err := f.db.Repositories().UploadSessions.MarkRejected(
		context.Background(),
		ingestion.MarkUploadStagedParams{
			AgentID:        session.AgentID,
			SessionID:      session.ID,
			ExpectedSHA256: session.ExpectedSHA256,
		},
		time.Now().UTC(),
	); err != nil {
		t.Fatalf("mark session %s rejected: %v", session.ID, err)
	}
}

func (f *recoveryFixture) markCommitted(t *testing.T, session ingestion.UploadSession) {
	t.Helper()

	f.markStaged(t, session)
	objectKey, err := s3.ObjectKey(session.ExpectedSHA256)
	if err != nil {
		t.Fatalf("build object key for session %s: %v", session.ID, err)
	}
	if err := f.db.Repositories().Versions.Commit(
		context.Background(),
		ingestion.CommitVersionParams{
			SessionID:             session.ID,
			AgentID:               session.AgentID,
			SourceID:              session.SourceID,
			RelativePath:          session.RelativePath,
			ObservationGeneration: session.ObservationGeneration,
			SizeBytes:             session.ExpectedSize,
			ContentSHA256:         session.ExpectedSHA256,
			ObjectKey:             objectKey,
			SourceMtimeNS:         session.SourceMTimeNs,
			SourceCtimeNS:         session.SourceCTimeNs,
			Now:                   time.Now().UTC(),
		},
	); err != nil {
		t.Fatalf("commit session %s: %v", session.ID, err)
	}
}

func (f *recoveryFixture) upload(t *testing.T, id string) ingestion.UploadSession {
	t.Helper()
	session, err := f.db.Repositories().UploadSessions.GetForUpload(
		context.Background(),
		ingestion.GetUploadSessionParams{AgentID: f.agentID, SessionID: id},
	)
	if err != nil {
		t.Fatalf("get upload session %s: %v", id, err)
	}
	return session
}

func TestUploadRecovery_MissingFileWithZeroOffset(t *testing.T) {
	fixture := newRecoveryFixture(t)
	session := fixture.newUpload(t, "missing-zero", "recovery/missing-zero", 1, nil, 100, 0, false, time.Hour)

	result, err := fixture.service.Recover(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if result.ResetOffsets != 0 || fixture.resetCalls != 0 {
		t.Fatalf("reset offsets=%d reset calls=%d, want 0", result.ResetOffsets, fixture.resetCalls)
	}
	if got := fixture.upload(t, session.ID).DurableOffset; got != 0 {
		t.Fatalf("durable offset = %d, want 0", got)
	}
}

func TestUploadRecovery_MissingFileWithNonZeroOffset(t *testing.T) {
	fixture := newRecoveryFixture(t)
	session := fixture.newUpload(t, "missing-offset", "recovery/missing-offset", 1, nil, 100, 64, false, time.Hour)

	result, err := fixture.service.Recover(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if result.ResetOffsets != 1 || fixture.resetCalls != 1 {
		t.Fatalf("reset offsets=%d reset calls=%d, want 1", result.ResetOffsets, fixture.resetCalls)
	}
	if got := fixture.upload(t, session.ID).DurableOffset; got != 0 {
		t.Fatalf("durable offset = %d, want 0", got)
	}

	second, err := fixture.service.Recover(context.Background())
	if err != nil {
		t.Fatalf("second recovery: %v", err)
	}
	if second.ResetOffsets != 0 || fixture.resetCalls != 1 {
		t.Fatalf("second recovery resets=%d total reset calls=%d, want 0 and 1", second.ResetOffsets, fixture.resetCalls)
	}
}

func TestUploadRecovery_FileMatchesDurableOffset(t *testing.T) {
	fixture := newRecoveryFixture(t)
	content := []byte("12345678")
	session := fixture.newUpload(t, "matching", "recovery/matching", 1, content, 100, 8, true, time.Hour)

	result, err := fixture.service.Recover(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if result.RecoveredSessions != 0 || fixture.resetCalls != 0 {
		t.Fatalf("recovered=%d resets=%d, want no recovery changes", result.RecoveredSessions, fixture.resetCalls)
	}
	if got := fixture.staging.ReadRawFile(t, session.ID); string(got) != string(content) {
		t.Fatalf("staging content = %q, want %q", got, content)
	}
}

func TestUploadRecovery_TruncatesUncommittedTail(t *testing.T) {
	fixture := newRecoveryFixture(t)
	session := fixture.newUpload(t, "tail", "recovery/tail", 1, []byte("committed-tail"), 100, 9, true, time.Hour)

	result, err := fixture.service.Recover(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if got := string(fixture.staging.ReadRawFile(t, session.ID)); got != "committed" {
		t.Fatalf("staging content = %q, want %q", got, "committed")
	}
	if result.TruncatedFiles != 1 || result.ResetOffsets != 0 {
		t.Fatalf("truncated=%d reset=%d, want 1 truncation and no reset", result.TruncatedFiles, result.ResetOffsets)
	}
	if got := fixture.upload(t, session.ID).DurableOffset; got != 9 {
		t.Fatalf("durable offset = %d, want 9", got)
	}
}

func TestUploadRecovery_ShortFileClearsAndResetsOffset(t *testing.T) {
	fixture := newRecoveryFixture(t)
	session := fixture.newUpload(t, "short", "recovery/short", 1, []byte("short"), 100, 8, true, time.Hour)

	result, err := fixture.service.Recover(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if got := fixture.staging.ReadRawFile(t, session.ID); len(got) != 0 {
		t.Fatalf("staging file was not cleared: %q", got)
	}
	if result.ResetOffsets != 1 || fixture.upload(t, session.ID).DurableOffset != 0 {
		t.Fatalf("reset offsets=%d durable=%d, want 1 and 0", result.ResetOffsets, fixture.upload(t, session.ID).DurableOffset)
	}
}

func TestUploadRecovery_RejectsInvalidOffsets(t *testing.T) {
	tests := []struct {
		name   string
		offset int64
		size   int64
	}{
		{name: "negative offset", offset: -1, size: 100},
		{name: "negative expected size", offset: 0, size: -1},
		{name: "offset exceeds expected size", offset: 101, size: 100},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fixture := newRecoveryFixture(t)
			fixture.newUpload(t, "invalid", "recovery/invalid", 1, nil, 100, 0, false, time.Hour)
			fixture.decorated.UploadSessions.ListActiveUploadForRecoveryFn = func(ctx context.Context) ([]ingestion.RecoverableUpload, error) {
				sessions, err := fixture.listActiveUploads(ctx)
				if err != nil {
					return nil, err
				}
				sessions[0].DurableOffset = tt.offset
				sessions[0].ExpectedSize = tt.size
				return sessions, nil
			}

			_, err := fixture.service.Recover(context.Background())
			if err == nil {
				t.Fatal("expected recovery error")
			}
			if fixture.resetCalls != 0 {
				t.Fatalf("invalid offsets triggered %d reset calls", fixture.resetCalls)
			}
		})
	}
}

func TestUploadRecovery_RejectsDuplicateSessionIDs(t *testing.T) {
	fixture := newRecoveryFixture(t)
	fixture.newUpload(t, "duplicate", "recovery/duplicate", 1, nil, 10, 0, false, time.Hour)
	fixture.decorated.UploadSessions.ListActiveUploadForRecoveryFn = func(ctx context.Context) ([]ingestion.RecoverableUpload, error) {
		sessions, err := fixture.listActiveUploads(ctx)
		if err != nil {
			return nil, err
		}
		return append(sessions, sessions[0]), nil
	}

	if _, err := fixture.service.Recover(context.Background()); err == nil {
		t.Fatal("expected duplicate session ID error")
	}
}

func TestUploadRecovery_RemovesOrphanFiles(t *testing.T) {
	fixture := newRecoveryFixture(t)
	known := fixture.newUpload(t, "known", "recovery/known", 1, []byte("known"), 10, 5, true, time.Hour)
	orphanID := uuid.NewString()
	orphan, err := fixture.staging.FS.Create(orphanID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := orphan.WriteAt([]byte("orphan"), 0); err != nil {
		_ = orphan.Close()
		t.Fatal(err)
	}
	if err := orphan.Close(); err != nil {
		t.Fatal(err)
	}

	result, err := fixture.service.Recover(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if result.RemovedOrphans != 1 {
		t.Fatalf("removed orphans = %d, want 1", result.RemovedOrphans)
	}
	if _, err := fixture.staging.FS.Open(orphanID); !errors.Is(err, staging.ErrStagingFileMissing) {
		t.Fatalf("orphan file still exists (open error: %v)", err)
	}
	if _, err := fixture.staging.FS.Open(known.ID); err != nil {
		t.Fatalf("known staging file was removed: %v", err)
	}
}

func TestUploadRecovery_DoesNotRemoveFilesForStagedOrTerminalSessions(t *testing.T) {
	fixture := newRecoveryFixture(t)

	staged := fixture.newUpload(t, "staged", "recovery/staged", 1, []byte("staged"), 6, 6, true, time.Hour)
	fixture.markStaged(t, staged)

	committed := fixture.newUpload(t, "committed", "recovery/committed", 1, []byte("committed"), 9, 9, true, time.Hour)
	fixture.markCommitted(t, committed)

	expired := fixture.newUpload(t, "expired", "recovery/expired", 1, []byte("expired"), 7, 0, true, time.Nanosecond)
	expireAt := expired.ExpiresAt.Add(time.Nanosecond)
	if _, err := fixture.db.Repositories().UploadSessions.ExpireUploads(context.Background(), expireAt, 10); err != nil {
		t.Fatalf("expire upload: %v", err)
	}

	superseded := fixture.newUpload(t, "superseded", "recovery/superseded", 1, []byte("old"), 3, 0, true, time.Hour)
	uploading := fixture.newUpload(t, "replacement", "recovery/superseded", 2, []byte("new generation"), 14, 0, true, time.Hour)

	rejected := fixture.newUpload(t, "rejected", "recovery/rejected", 1, []byte("rejected"), 8, 8, true, time.Hour)
	fixture.markRejected(t, rejected)

	result, err := fixture.service.Recover(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if result.RemovedOrphans != 4 {
		t.Fatalf("removed orphans = %d, want 4", result.RemovedOrphans)
	}
	if fixture.resetCalls != 0 || result.ResetOffsets != 0 {
		t.Fatalf("terminal sessions caused resets=%d calls=%d, want 0", result.ResetOffsets, fixture.resetCalls)
	}

	entries, err := fixture.staging.FS.List()
	if err != nil {
		t.Fatalf("list retained staging files: %v", err)
	}
	if len(entries) != 2 {
		t.Fatalf("retained files = %d, want 2", len(entries))
	}
	for _, session := range []ingestion.UploadSession{staged, uploading} {
		if _, err := fixture.staging.FS.Open(session.ID); err != nil {
			t.Errorf("staging file for %s was removed: %v", session.ID, err)
		}
	}
	if got := fixture.upload(t, superseded.ID).State; got != ingestion.UploadStateSuperseded {
		t.Fatalf("superseded upload state = %s", got)
	}
	if got := fixture.upload(t, expired.ID).State; got != ingestion.UploadStateExpired {
		t.Fatalf("expired upload state = %s", got)
	}
}

func TestUploadRecovery_StagedSessionWithMissingFileIsNotReset(t *testing.T) {
	fixture := newRecoveryFixture(t)
	session := fixture.newUpload(t, "staged-missing", "recovery/staged-missing", 1, []byte("staged"), 6, 6, true, time.Hour)
	fixture.markStaged(t, session)
	if err := fixture.staging.FS.Remove(session.ID); err != nil {
		t.Fatalf("remove staged file: %v", err)
	}

	result, err := fixture.service.Recover(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(result.StagedSessions) != 1 || result.StagedSessions[0].ID != session.ID {
		t.Fatalf("staged sessions=%v, want session %s", result.StagedSessions, session.ID)
	}
	if fixture.resetCalls != 0 || result.ResetOffsets != 0 {
		t.Fatalf("reset calls=%d result resets=%d, want 0", fixture.resetCalls, result.ResetOffsets)
	}
	if got := fixture.upload(t, session.ID).State; got != ingestion.UploadStateStaged {
		t.Fatalf("state=%s, want STAGED", got)
	}
}

func TestUploadRecovery_ReportsMalformedStagingEntry(t *testing.T) {
	fixture := newRecoveryFixture(t)
	fixture.staging.WriteRawFile(t, "not-a-session-id", []byte("invalid"))

	_, err := fixture.service.Recover(context.Background())
	if !errors.Is(err, staging.ErrInvalidSessionID) {
		t.Fatalf("error=%v, want ErrInvalidSessionID", err)
	}
}

func TestUploadRecovery_RejectsNonRegularStagingEntries(t *testing.T) {
	tests := []struct {
		name  string
		build func(*testing.T, *testutil.Staging, string)
	}{
		{
			name: "directory",
			build: func(t *testing.T, fixture *testutil.Staging, id string) {
				t.Helper()
				if err := os.Mkdir(fixture.RawPath(id), 0700); err != nil {
					t.Fatal(err)
				}
			},
		},
		{
			name: "symlink",
			build: func(t *testing.T, fixture *testutil.Staging, id string) {
				t.Helper()
				if err := os.Symlink("missing-target", fixture.RawPath(id)); err != nil {
					t.Fatal(err)
				}
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fixture := newRecoveryFixture(t)
			tt.build(t, fixture.staging, uuid.NewString())

			_, err := fixture.service.Recover(context.Background())
			if !errors.Is(err, staging.ErrNotRegularFile) {
				t.Fatalf("error=%v, want ErrNotRegularFile", err)
			}
		})
	}
}

func TestUploadRecovery_DatabaseListFailureDoesNotTouchStaging(t *testing.T) {
	fixture := newRecoveryFixture(t)
	session := fixture.newUpload(t, "db-failure", "recovery/db-failure", 1, []byte("keep"), 4, 0, true, time.Hour)
	fixture.decorated.UploadSessions.ListActiveUploadForRecoveryFn = func(context.Context) ([]ingestion.RecoverableUpload, error) {
		return nil, errors.New("database unavailable")
	}
	listCalls := 0
	fixture.storage.ListFn = func() ([]staging.Entry, error) {
		listCalls++
		return fixture.staging.FS.List()
	}

	if _, err := fixture.service.Recover(context.Background()); err == nil {
		t.Fatal("expected database list error")
	}
	if listCalls != 0 {
		t.Fatalf("staging list calls = %d, want 0", listCalls)
	}
	if _, err := fixture.staging.FS.Open(session.ID); err != nil {
		t.Fatalf("staging file was touched after database failure: %v", err)
	}
}

func TestUploadRecovery_StagingListFailure(t *testing.T) {
	fixture := newRecoveryFixture(t)
	fixture.storage.ListFn = func() ([]staging.Entry, error) {
		return nil, errors.New("filesystem unavailable")
	}

	if _, err := fixture.service.Recover(context.Background()); err == nil {
		t.Fatal("expected staging list error")
	}
}

func TestUploadRecovery_TruncateFailureDoesNotResetOffset(t *testing.T) {
	fixture := newRecoveryFixture(t)
	session := fixture.newUpload(t, "truncate-failure", "recovery/truncate-failure", 1, []byte("short"), 100, 8, true, time.Hour)
	wantErr := errors.New("disk error")
	fixture.storage.OpenFn = func(id string) (staging.File, error) {
		file, err := fixture.staging.FS.Open(id)
		if err != nil {
			return nil, err
		}
		return &testutil.StagingFileDecorator{
			File: file,
			TruncateFn: func(int64) error {
				return wantErr
			},
		}, nil
	}

	if _, err := fixture.service.Recover(context.Background()); !errors.Is(err, wantErr) {
		t.Fatalf("error = %v, want truncate failure", err)
	}
	if fixture.resetCalls != 0 || fixture.upload(t, session.ID).DurableOffset != 8 {
		t.Fatal("database offset changed after truncate failure")
	}
}

func TestUploadRecovery_SyncFailureDoesNotResetOffset(t *testing.T) {
	fixture := newRecoveryFixture(t)
	session := fixture.newUpload(t, "sync-failure", "recovery/sync-failure", 1, []byte("short"), 100, 8, true, time.Hour)
	wantErr := errors.New("disk sync failure")
	fixture.storage.OpenFn = func(id string) (staging.File, error) {
		file, err := fixture.staging.FS.Open(id)
		if err != nil {
			return nil, err
		}
		return &testutil.StagingFileDecorator{
			File: file,
			SyncFn: func() error {
				return wantErr
			},
		}, nil
	}

	if _, err := fixture.service.Recover(context.Background()); !errors.Is(err, wantErr) {
		t.Fatalf("error = %v, want sync failure", err)
	}
	if fixture.resetCalls != 0 || fixture.upload(t, session.ID).DurableOffset != 8 {
		t.Fatal("database offset changed after sync failure")
	}
}

func TestUploadRecovery_DatabaseResetFailure(t *testing.T) {
	fixture := newRecoveryFixture(t)
	session := fixture.newUpload(t, "reset-failure", "recovery/reset-failure", 1, []byte("short"), 100, 8, true, time.Hour)
	fixture.resetErr = errors.New("database unavailable")

	if _, err := fixture.service.Recover(context.Background()); !errors.Is(err, fixture.resetErr) {
		t.Fatalf("error = %v, want database reset error", err)
	}
	if got := fixture.upload(t, session.ID).DurableOffset; got != 8 {
		t.Fatalf("durable offset = %d, want 8", got)
	}

	fixture.resetErr = nil
	result, err := fixture.service.Recover(context.Background())
	if err != nil {
		t.Fatalf("retry recovery after reset failure: %v", err)
	}
	if result.ResetOffsets != 1 || fixture.upload(t, session.ID).DurableOffset != 0 {
		t.Fatalf("retry result resets=%d durable=%d, want 1 and 0", result.ResetOffsets, fixture.upload(t, session.ID).DurableOffset)
	}
}

func TestUploadRecovery_CalculatesActualStagingBytes(t *testing.T) {
	fixture := newRecoveryFixture(t)
	uploading := fixture.newUpload(t, "five-bytes", "recovery/five-bytes", 1, []byte("12345"), 10, 5, true, time.Hour)
	staged := fixture.newUpload(t, "three-bytes", "recovery/three-bytes", 1, []byte("123"), 3, 3, true, time.Hour)
	fixture.markStaged(t, staged)

	result, err := fixture.service.Recover(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if result.TotalStagingBytes != 8 {
		t.Fatalf("total staging bytes = %d, want 8", result.TotalStagingBytes)
	}
	if got := fixture.upload(t, uploading.ID).DurableOffset; got != 5 {
		t.Fatalf("uploading durable offset = %d, want 5", got)
	}
}

func TestUploadRecovery_CanceledContext(t *testing.T) {
	fixture := newRecoveryFixture(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	if _, err := fixture.service.Recover(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("error = %v, want context.Canceled", err)
	}
}

func TestUploadRecovery_OrphanRemovalFailure(t *testing.T) {
	fixture := newRecoveryFixture(t)
	orphanID := uuid.NewString()
	file, err := fixture.staging.FS.Create(orphanID)
	if err != nil {
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
	wantErr := errors.New("permission denied")
	fixture.storage.RemoveFn = func(string) error {
		return wantErr
	}

	if _, err := fixture.service.Recover(context.Background()); !errors.Is(err, wantErr) {
		t.Fatalf("error = %v, want orphan removal error", err)
	}
}

func TestUploadRecovery_TotalSizeFailure(t *testing.T) {
	fixture := newRecoveryFixture(t)
	fixture.storage.TotalSizeFn = func() (int64, error) {
		return 0, errors.New("stat failure")
	}

	if _, err := fixture.service.Recover(context.Background()); err == nil {
		t.Fatal("expected total size error")
	}
}

func TestUploadRecovery_StagingStatFailure(t *testing.T) {
	fixture := newRecoveryFixture(t)
	fixture.newUpload(t, "stat-failure", "recovery/stat-failure", 1, []byte("123"), 10, 3, true, time.Hour)
	wantErr := errors.New("stat failure")
	fixture.storage.OpenFn = func(id string) (staging.File, error) {
		file, err := fixture.staging.FS.Open(id)
		if err != nil {
			return nil, err
		}
		return &testutil.StagingFileDecorator{
			File: file,
			StatFn: func() (os.FileInfo, error) {
				return nil, wantErr
			},
		}, nil
	}

	if _, err := fixture.service.Recover(context.Background()); !errors.Is(err, wantErr) {
		t.Fatalf("error = %v, want stat error", err)
	}
}
