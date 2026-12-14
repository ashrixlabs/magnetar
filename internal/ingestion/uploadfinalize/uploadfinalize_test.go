package uploadfinalize

import (
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"sync"
	"testing"
	"time"

	. "github.com/ashrixlabs/magnetar/internal/ingestion"
	"github.com/ashrixlabs/magnetar/internal/storage/s3"
	"github.com/ashrixlabs/magnetar/internal/storage/staging"
	"github.com/ashrixlabs/magnetar/internal/testutil"
)

type finalizerFixture struct {
	db        testutil.TestDB
	staging   *testutil.Staging
	storage   *testutil.StagingDecorator
	decorated *testutil.DecoratedRepositories
	service   *UploadFinalizeService
	agentID   string
	sourceID  string
	sessionID string

	mu             sync.Mutex
	getCalls       int
	stagedCalls    int
	rejectedCalls  int
	activeGets     int
	maxActiveGets  int
	getStarted     chan struct{}
	getTwoStarted  chan struct{}
	getRelease     chan struct{}
	getStartOnce   sync.Once
	getTwoOnce     sync.Once
	getReleaseOnce sync.Once
}

func newFinalizerTest(t *testing.T, content, expected []byte) *finalizerFixture {
	t.Helper()

	fixture := newFinalizerFixture(t, 1, 2)
	session := fixture.newUpload(
		t,
		"primary",
		content,
		expected,
		int64(len(content)),
		int64(len(content)),
		content != nil,
	)
	fixture.sessionID = session.ID

	t.Cleanup(func() {
		postgres, ok := fixture.db.(*testutil.Postgres)
		if !ok {
			return
		}
		if postgres.DB == nil {
			return
		}
		if _, err := postgres.DB.Exec(context.Background(), "DELETE FROM ingested_versions WHERE session_id = $1", fixture.sessionID); err != nil {
			t.Errorf("clean up created ingested_version: %v", err)
		}
		if _, err := postgres.DB.Exec(context.Background(), "DELETE FROM upload_sessions WHERE id = $1", fixture.sessionID); err != nil {
			t.Errorf("clean up created session: %v", err)
		}
	})

	return fixture
}

func newFinalizerFixture(t *testing.T, workers, queueSize int) *finalizerFixture {
	t.Helper()

	db := testutil.NewTestDB(t)
	agent := db.SeedAgent(t, "upload-finalize-agent")
	source := db.SeedSource(t, agent.ID, 1<<30)
	fixture := &finalizerFixture{
		db:        db,
		staging:   testutil.NewStaging(t),
		decorated: db.Decorated(),
		agentID:   agent.ID,
		sourceID:  source.ID,
	}
	fixture.storage = fixture.staging.Decorator()

	fixture.decorated.UploadSessions.GetForUploadFn = func(
		ctx context.Context,
		params GetUploadSessionParams,
	) (UploadSession, error) {
		fixture.mu.Lock()
		fixture.getCalls++
		fixture.activeGets++
		if fixture.activeGets > fixture.maxActiveGets {
			fixture.maxActiveGets = fixture.activeGets
		}
		started, twoStarted, release := fixture.getStarted, fixture.getTwoStarted, fixture.getRelease
		active := fixture.activeGets
		fixture.mu.Unlock()

		if started != nil {
			fixture.getStartOnce.Do(func() { close(started) })
		}
		if active >= 2 && twoStarted != nil {
			fixture.getTwoOnce.Do(func() { close(twoStarted) })
		}
		if release != nil {
			<-release
		}

		session, err := fixture.db.Repositories().UploadSessions.GetForUpload(ctx, params)
		fixture.mu.Lock()
		fixture.activeGets--
		fixture.mu.Unlock()
		return session, err
	}
	fixture.decorated.UploadSessions.MarkStagedFn = func(
		ctx context.Context,
		params MarkUploadStagedParams,
		now time.Time,
	) error {
		fixture.mu.Lock()
		fixture.stagedCalls++
		fixture.mu.Unlock()
		return fixture.db.Repositories().UploadSessions.MarkStaged(ctx, params, now)
	}
	fixture.decorated.UploadSessions.MarkRejectedFn = func(
		ctx context.Context,
		params MarkUploadStagedParams,
		now time.Time,
	) error {
		fixture.mu.Lock()
		fixture.rejectedCalls++
		fixture.mu.Unlock()
		return fixture.db.Repositories().UploadSessions.MarkRejected(ctx, params, now)
	}

	service, err := NewUploadFinalizeService(
		fixture.decorated.Repositories().UploadSessions,
		fixture.storage,
		workers,
		queueSize,
	)
	if err != nil {
		t.Fatalf("create upload finalizer: %v", err)
	}

	fixture.service = service

	t.Cleanup(service.Close)

	return fixture
}

func (f *finalizerFixture) blockStagingReads(t *testing.T) (<-chan struct{}, func()) {
	t.Helper()
	started := make(chan struct{})
	release := make(chan struct{})
	var startedOnce sync.Once
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(unblock)

	f.storage.OpenFn = func(sessionID string) (staging.File, error) {
		file, err := f.staging.FS.Open(sessionID)
		if err != nil {
			return nil, err
		}
		return &testutil.StagingFileDecorator{
			File: file,
			ReadAtFn: func(p []byte, offset int64) (int, error) {
				startedOnce.Do(func() { close(started) })
				<-release
				return file.ReadAt(p, offset)
			},
		}, nil
	}
	return started, unblock
}

func (f *finalizerFixture) newUpload(
	t *testing.T,
	name string,
	content, expected []byte,
	expectedSize, durableOffset int64,
	createFile bool,
) UploadSession {
	t.Helper()

	now := time.Now().UTC()
	created, err := f.db.Repositories().UploadSessions.InitUpload(
		context.Background(),
		InitUploadRequest{
			AgentID:               f.agentID,
			SourceID:              f.sourceID,
			RelativePath:          "finalize/" + name + ".bin",
			ObservationGeneration: 1,
			ExpectedSize:          expectedSize,
			ExpectedSHA256:        append([]byte(nil), expected...),
		},
		now,
		time.Hour,
	)
	if err != nil {
		t.Fatalf("initialize upload %q: %v", name, err)
	}
	if created.Disposition != InitUploadNewSession || created.Session == nil {
		t.Fatalf("initialize upload %q returned %+v, want a new session", name, created)
	}
	if durableOffset > 0 {
		if err := f.db.Repositories().UploadSessions.AdvanceOffset(
			context.Background(),
			AdvanceUploadOffsetParams{
				AgentID:        f.agentID,
				SessionID:      created.Session.ID,
				ExpectedOffset: 0,
				NewOffset:      durableOffset,
			},
			now,
		); err != nil {
			t.Fatalf("advance upload %q: %v", name, err)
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

	return f.upload(t, created.Session.ID)
}

func (f *finalizerFixture) upload(t *testing.T, sessionID string) UploadSession {
	t.Helper()
	session, err := f.db.Repositories().UploadSessions.GetForUpload(
		context.Background(),
		GetUploadSessionParams{AgentID: f.agentID, SessionID: sessionID},
	)
	if err != nil {
		t.Fatalf("get upload session %s: %v", sessionID, err)
	}
	return session
}

func (f *finalizerFixture) finalize(ctx context.Context, sessionID string) error {
	return f.service.FinalizeUpload(ctx, FinalizeUploadParams{
		AgentID:   f.agentID,
		SessionID: sessionID,
	})
}

func (f *finalizerFixture) counters() (gets, staged, rejected, maxActive int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.getCalls, f.stagedCalls, f.rejectedCalls, f.maxActiveGets
}

func (f *finalizerFixture) blockGet(t *testing.T, waitForTwo bool) {
	t.Helper()
	f.mu.Lock()
	f.getStarted = make(chan struct{})
	f.getRelease = make(chan struct{})
	if waitForTwo {
		f.getTwoStarted = make(chan struct{})
	}
	f.mu.Unlock()
	t.Cleanup(f.releaseGets)
}

func (f *finalizerFixture) releaseGets() {
	f.mu.Lock()
	release := f.getRelease
	f.mu.Unlock()
	if release != nil {
		f.getReleaseOnce.Do(func() { close(release) })
	}
}

func (f *finalizerFixture) markStaged(t *testing.T, session UploadSession) {
	t.Helper()
	if err := f.db.Repositories().UploadSessions.MarkStaged(
		context.Background(),
		MarkUploadStagedParams{
			AgentID:        session.AgentID,
			SessionID:      session.ID,
			ExpectedSHA256: session.ExpectedSHA256,
		},
		time.Now().UTC(),
	); err != nil {
		t.Fatalf("mark session %s staged: %v", session.ID, err)
	}
}

func (f *finalizerFixture) markCommitted(t *testing.T, session UploadSession) {
	t.Helper()
	f.markStaged(t, session)
	objectKey, err := s3.ObjectKey(session.ExpectedSHA256)
	if err != nil {
		t.Fatalf("build object key: %v", err)
	}
	if err := f.db.Repositories().Versions.Commit(
		context.Background(),
		CommitVersionParams{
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

func TestFinalizer_FinalizeUpload_VerifiesAndStages(t *testing.T) {
	content := []byte("magnetar finalization")
	digest := sha256.Sum256(content)
	fixture := newFinalizerTest(t, content, digest[:])

	if err := fixture.finalize(context.Background(), fixture.sessionID); err != nil {
		t.Fatal(err)
	}
	session := fixture.upload(t, fixture.sessionID)
	_, staged, _, _ := fixture.counters()
	if session.State != UploadStateStaged || staged != 1 {
		t.Fatalf("state=%s staged calls=%d", session.State, staged)
	}
}

func TestFinalizer_FinalizeUpload_RejectsHashMismatch(t *testing.T) {
	content := []byte("actual bytes")
	wrong := sha256.Sum256([]byte("different bytes"))
	fixture := newFinalizerTest(t, content, wrong[:])

	err := fixture.finalize(context.Background(), fixture.sessionID)
	if !errors.Is(err, ErrUploadIntegrityMismatch) {
		t.Fatalf("error=%v, want integrity mismatch", err)
	}
	session := fixture.upload(t, fixture.sessionID)
	_, _, rejected, _ := fixture.counters()
	if session.State != UploadStateRejected || rejected != 1 {
		t.Fatalf("state=%s rejected calls=%d", session.State, rejected)
	}
}

func TestFinalizer_FinalizeUpload_RejectsIncomplete(t *testing.T) {
	content := []byte("some bytes")
	digest := sha256.Sum256(content)
	fixture := newFinalizerTest(t, content, digest[:])
	session := fixture.upload(t, fixture.sessionID)

	// directly setting the new offset to 0 with advanceoffset fails; so we first resetforrecovery to 0
	if err := fixture.db.Repositories().UploadSessions.ResetOffsetForRecovery(
		context.Background(),
		session.ID,
		session.DurableOffset,
		time.Now().UTC(),
	); err != nil {
		t.Fatal(err)
	}
	// Set back to expectedsize-1; directly setting the new offset to 0 fails
	if err := fixture.db.Repositories().UploadSessions.AdvanceOffset(
		context.Background(),
		AdvanceUploadOffsetParams{
			AgentID:        fixture.agentID,
			SessionID:      session.ID,
			ExpectedOffset: 0,
			NewOffset:      session.ExpectedSize - 1,
		},
		time.Now().UTC(),
	); err != nil {
		t.Fatal(err)
	}

	err := fixture.finalize(context.Background(), session.ID)
	if !errors.Is(err, ErrUploadIncomplete) {
		t.Fatalf("error=%v, want incomplete", err)
	}
	_, staged, _, _ := fixture.counters()
	if staged != 0 {
		t.Fatal("incomplete upload must not become STAGED")
	}
}

func TestFinalizer_FinalizeUpload_RejectsMissingStaging(t *testing.T) {
	digest := sha256.Sum256([]byte("missing"))
	fixture := newFinalizerTest(t, nil, digest[:])
	session := fixture.newUpload(t, "missing-file", nil, digest[:], 7, 7, false)

	err := fixture.finalize(context.Background(), session.ID)
	if !errors.Is(err, ErrStagingRecoveryRequired) {
		t.Fatalf("error=%v, want recovery required", err)
	}
}

func TestFinalizer_FinalizeUpload_RejectsWrongFileSize(t *testing.T) {
	content := []byte("actual")
	digest := sha256.Sum256(content)
	fixture := newFinalizerTest(t, content, digest[:])
	session := fixture.newUpload(t, "wrong-size", content, digest[:], 7, 7, true)

	err := fixture.finalize(context.Background(), session.ID)
	if !errors.Is(err, ErrStagingRecoveryRequired) {
		t.Fatalf("error=%v, want recovery required", err)
	}
}

func TestFinalizer_FinalizeUpload_RejectsFileLongerThanExpected(t *testing.T) {
	content := []byte("actual")
	digest := sha256.Sum256(content)
	fixture := newFinalizerTest(t, content, digest[:])
	session := fixture.newUpload(t, "long-file", content, digest[:], int64(len(content)-1), int64(len(content)-1), true)

	err := fixture.finalize(context.Background(), session.ID)
	if !errors.Is(err, ErrStagingRecoveryRequired) {
		t.Fatalf("error=%v, want recovery required", err)
	}
	if got := fixture.upload(t, session.ID).State; got != UploadStateUploading {
		t.Fatalf("state=%s, want UPLOADING", got)
	}
}

func TestFinalizer_FinalizeUpload_RejectsInvalidExpectedHash(t *testing.T) {
	content := []byte("invalid expected hash")
	digest := sha256.Sum256(content)
	fixture := newFinalizerTest(t, content, digest[:])
	fixture.decorated.UploadSessions.GetForUploadFn = func(
		ctx context.Context,
		params GetUploadSessionParams,
	) (UploadSession, error) {
		session, err := fixture.db.Repositories().UploadSessions.GetForUpload(ctx, params)
		if err == nil {
			session.ExpectedSHA256 = []byte{1, 2}
		}
		return session, err
	}

	if err := fixture.finalize(context.Background(), fixture.sessionID); !errors.Is(err, ErrInvalidUploadRequest) {
		t.Fatalf("error=%v, want ErrInvalidUploadRequest", err)
	}
	_, staged, _, _ := fixture.counters()
	if staged != 0 {
		t.Fatalf("MarkStaged calls=%d, want 0", staged)
	}
}

func TestFinalizer_FinalizeUpload_StagingReadFailureDoesNotStage(t *testing.T) {
	content := []byte("read failure")
	digest := sha256.Sum256(content)
	fixture := newFinalizerTest(t, content, digest[:])
	readErr := io.ErrUnexpectedEOF
	fixture.storage.OpenFn = func(sessionID string) (staging.File, error) {
		file, err := fixture.staging.FS.Open(sessionID)
		if err != nil {
			return nil, err
		}
		return &testutil.StagingFileDecorator{
			File: file,
			ReadAtFn: func([]byte, int64) (int, error) {
				return 0, readErr
			},
		}, nil
	}

	if err := fixture.finalize(context.Background(), fixture.sessionID); !errors.Is(err, readErr) {
		t.Fatalf("error=%v, want staging read failure", err)
	}
	if got := fixture.upload(t, fixture.sessionID).State; got != UploadStateUploading {
		t.Fatalf("state=%s, want UPLOADING", got)
	}
	_, staged, rejected, _ := fixture.counters()
	if staged != 0 || rejected != 0 {
		t.Fatalf("state transition calls: staged=%d rejected=%d, want neither", staged, rejected)
	}
}

func TestFinalizer_FinalizeUpload_CannotStageAfterSessionChanges(t *testing.T) {
	tests := []struct {
		name        string
		wantState   UploadState
		wantErr     error
		changeState func(*testing.T, *finalizerFixture, UploadSession, func(time.Time))
	}{
		{
			name:      "expires during hashing",
			wantState: UploadStateUploading,
			wantErr:   ErrUploadSessionExpired,
			changeState: func(_ *testing.T, _ *finalizerFixture, session UploadSession, setNow func(time.Time)) {
				setNow(session.ExpiresAt.Add(time.Second))
			},
		},
		{
			name:      "superseded during hashing",
			wantState: UploadStateSuperseded,
			wantErr:   ErrUploadSessionNotActive,
			changeState: func(t *testing.T, fixture *finalizerFixture, session UploadSession, _ func(time.Time)) {
				t.Helper()
				replacement := []byte("replacement generation")
				digest := sha256.Sum256(replacement)
				created, err := fixture.db.Repositories().UploadSessions.InitUpload(
					context.Background(),
					InitUploadRequest{
						AgentID:               session.AgentID,
						SourceID:              session.SourceID,
						RelativePath:          session.RelativePath,
						ObservationGeneration: session.ObservationGeneration + 1,
						ExpectedSize:          int64(len(replacement)),
						ExpectedSHA256:        digest[:],
					},
					time.Now().UTC(),
					time.Hour,
				)
				if err != nil {
					t.Fatalf("create replacement generation: %v", err)
				}
				if created.Disposition != InitUploadNewSession {
					t.Fatalf("replacement disposition=%v, want new session", created.Disposition)
				}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			content := []byte("session changes during hashing")
			digest := sha256.Sum256(content)
			fixture := newFinalizerTest(t, content, digest[:])
			session := fixture.upload(t, fixture.sessionID)
			var clockMu sync.Mutex
			currentTime := time.Now().UTC()
			fixture.service.now = func() time.Time {
				clockMu.Lock()
				defer clockMu.Unlock()
				return currentTime
			}
			setNow := func(now time.Time) {
				clockMu.Lock()
				currentTime = now
				clockMu.Unlock()
			}
			started, unblock := fixture.blockStagingReads(t)
			result := make(chan error, 1)
			go func() { result <- fixture.finalize(context.Background(), session.ID) }()
			select {
			case <-started:
			case <-time.After(time.Second):
				t.Fatal("finalizer did not begin reading staging file")
			}

			tt.changeState(t, fixture, session, setNow)
			unblock()

			select {
			case err := <-result:
				if !errors.Is(err, tt.wantErr) {
					t.Fatalf("error=%v, want %v", err, tt.wantErr)
				}
			case <-time.After(time.Second):
				t.Fatal("finalization did not return")
			}
			if got := fixture.upload(t, session.ID).State; got != tt.wantState {
				t.Fatalf("state=%s, want %s", got, tt.wantState)
			}
		})
	}
}

func TestFinalizer_FinalizeUpload_AlreadyStagedIsIdempotent(t *testing.T) {
	content := []byte("already staged")
	digest := sha256.Sum256(content)
	fixture := newFinalizerTest(t, content, digest[:])
	session := fixture.upload(t, fixture.sessionID)
	fixture.markStaged(t, session)

	if err := fixture.finalize(context.Background(), session.ID); err != nil {
		t.Fatal(err)
	}
	_, staged, _, _ := fixture.counters()
	if staged != 0 {
		t.Fatalf("already-staged session caused %d additional state transitions", staged)
	}
}

func TestFinalizer_FinalizeUpload_CallerCancellationDoesNotCancelAcceptedJob(t *testing.T) {
	content := []byte("accepted work")
	digest := sha256.Sum256(content)
	fixture := newFinalizerTest(t, content, digest[:])
	sessionID := fixture.sessionID
	fixture.blockGet(t, false)

	ctx, cancel := context.WithCancel(context.Background())
	firstResult := make(chan error, 1)
	go func() { firstResult <- fixture.finalize(ctx, sessionID) }()
	<-fixture.getStarted
	cancel()
	if err := <-firstResult; !errors.Is(err, context.Canceled) {
		t.Fatalf("first caller error=%v, want context canceled", err)
	}

	secondResult := make(chan error, 1)
	go func() { secondResult <- fixture.finalize(context.Background(), sessionID) }()
	deadline := time.Now().Add(time.Second)
	for {
		fixture.service.mu.Lock()
		job := fixture.service.inFlight[fixture.agentID+":"+sessionID]
		joined := job != nil && job.waiters == 1
		fixture.service.mu.Unlock()
		if joined {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("retry did not join accepted finalization")
		}
		time.Sleep(time.Millisecond)
	}
	fixture.releaseGets()

	if err := <-secondResult; err != nil {
		t.Fatal(err)
	}
	if got := fixture.upload(t, sessionID).State; got != UploadStateStaged {
		t.Fatalf("state=%s", got)
	}
}

func TestFinalizer_FinalizeUpload_AlreadyCommittedIsIdempotent(t *testing.T) {
	content := []byte("already committed")
	digest := sha256.Sum256(content)
	fixture := newFinalizerTest(t, content, digest[:])
	session := fixture.upload(t, fixture.sessionID)
	fixture.markCommitted(t, session)

	if err := fixture.finalize(context.Background(), session.ID); err != nil {
		t.Fatal(err)
	}
	_, staged, _, _ := fixture.counters()
	if staged != 0 {
		t.Fatal("committed session must not be transitioned")
	}
}

func TestFinalizer_FinalizeUpload_DoesNotResurrectRejectedSession(t *testing.T) {
	content := []byte("already rejected")
	digest := sha256.Sum256(content)
	fixture := newFinalizerTest(t, content, digest[:])
	session := fixture.upload(t, fixture.sessionID)
	if err := fixture.db.Repositories().UploadSessions.MarkRejected(
		context.Background(),
		MarkUploadStagedParams{
			AgentID:        session.AgentID,
			SessionID:      session.ID,
			ExpectedSHA256: session.ExpectedSHA256,
		},
		time.Now().UTC(),
	); err != nil {
		t.Fatalf("mark session rejected: %v", err)
	}

	if err := fixture.finalize(context.Background(), session.ID); !errors.Is(err, ErrUploadSessionNotActive) {
		t.Fatalf("error=%v, want ErrUploadSessionNotActive", err)
	}
	if got := fixture.upload(t, session.ID).State; got != UploadStateRejected {
		t.Fatalf("state=%s, want REJECTED", got)
	}
	_, staged, _, _ := fixture.counters()
	if staged != 0 {
		t.Fatalf("MarkStaged calls=%d, want 0", staged)
	}
}

func TestFinalizer_EmptyFile(t *testing.T) {
	digest := sha256.Sum256(nil)
	fixture := newFinalizerTest(t, nil, digest[:])

	if err := fixture.finalize(context.Background(), fixture.sessionID); err != nil {
		t.Fatal(err)
	}
	if got := fixture.upload(t, fixture.sessionID).State; got != UploadStateStaged {
		t.Fatalf("state=%s", got)
	}
}

func TestFinalizer_FinalizeUpload_CoalescesSameSession(t *testing.T) {
	content := []byte("coalesced finalization")
	digest := sha256.Sum256(content)
	fixture := newFinalizerTest(t, content, digest[:])
	sessionID := fixture.sessionID
	fixture.blockGet(t, false)

	results := make(chan error, 2)
	go func() { results <- fixture.finalize(context.Background(), sessionID) }()
	<-fixture.getStarted
	go func() { results <- fixture.finalize(context.Background(), sessionID) }()
	deadline := time.Now().Add(time.Second)
	for {
		fixture.service.mu.Lock()
		job := fixture.service.inFlight[fixture.agentID+":"+sessionID]
		joined := job != nil && job.waiters == 1
		fixture.service.mu.Unlock()
		if joined {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("second caller did not join in-flight finalization")
		}
		time.Sleep(time.Millisecond)
	}
	fixture.releaseGets()

	for i := 0; i < 2; i++ {
		if err := <-results; err != nil {
			t.Fatal(err)
		}
	}
	gets, staged, _, _ := fixture.counters()
	if gets != 1 {
		t.Fatalf("repository GetForUpload calls=%d, want 1", gets)
	}
	if staged != 1 {
		t.Fatalf("MarkStaged calls=%d, want 1", staged)
	}
}

func TestFinalizer_TwoWorkersProcessDifferentSessionsConcurrently(t *testing.T) {
	contentA := []byte("first file")
	contentB := []byte("second file")
	hashA := sha256.Sum256(contentA)
	hashB := sha256.Sum256(contentB)
	fixture := newFinalizerFixture(t, 2, 2)
	sessionA := fixture.newUpload(t, "parallel-a", contentA, hashA[:], int64(len(contentA)), int64(len(contentA)), true)
	sessionB := fixture.newUpload(t, "parallel-b", contentB, hashB[:], int64(len(contentB)), int64(len(contentB)), true)
	fixture.sessionID = sessionA.ID
	fixture.blockGet(t, true)

	results := make(chan error, 2)
	go func() { results <- fixture.finalize(context.Background(), sessionA.ID) }()
	go func() { results <- fixture.finalize(context.Background(), sessionB.ID) }()

	select {
	case <-fixture.getTwoStarted:
	case <-time.After(2 * time.Second):
		fixture.releaseGets()
		t.Fatal("two finalization jobs did not execute concurrently")
	}
	fixture.releaseGets()
	for i := 0; i < 2; i++ {
		if err := <-results; err != nil {
			t.Fatalf("finalization failed: %v", err)
		}
	}

	_, _, _, maxActive := fixture.counters()
	if maxActive < 2 {
		t.Fatalf("maximum concurrent repository calls = %d, want at least 2", maxActive)
	}
	if got := fixture.upload(t, sessionA.ID).State; got != UploadStateStaged {
		t.Errorf("session A state = %s, want STAGED", got)
	}
	if got := fixture.upload(t, sessionB.ID).State; got != UploadStateStaged {
		t.Errorf("session B state = %s, want STAGED", got)
	}
}

func waitForFinalizerJob(t *testing.T, fixture *finalizerFixture, sessionID string) {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for {
		fixture.service.mu.Lock()
		accepted := fixture.service.inFlight[fixture.agentID+":"+sessionID] != nil
		fixture.service.mu.Unlock()
		if accepted {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("finalization job for %s was not admitted", sessionID)
		}
		time.Sleep(time.Millisecond)
	}
}

func TestFinalizer_FinalizeUpload_QueueFullRejectsImmediately(t *testing.T) {
	fixture := newFinalizerFixture(t, 1, 1)
	contentA := []byte("queue session A")
	contentB := []byte("queue session B")
	contentC := []byte("queue session C")
	hashA := sha256.Sum256(contentA)
	hashB := sha256.Sum256(contentB)
	hashC := sha256.Sum256(contentC)
	sessionA := fixture.newUpload(t, "queue-a", contentA, hashA[:], int64(len(contentA)), int64(len(contentA)), true)
	sessionB := fixture.newUpload(t, "queue-b", contentB, hashB[:], int64(len(contentB)), int64(len(contentB)), true)
	sessionC := fixture.newUpload(t, "queue-c", contentC, hashC[:], int64(len(contentC)), int64(len(contentC)), true)
	fixture.blockGet(t, false)

	resultA := make(chan error, 1)
	go func() { resultA <- fixture.finalize(context.Background(), sessionA.ID) }()
	select {
	case <-fixture.getStarted:
	case <-time.After(time.Second):
		t.Fatal("first finalization did not start")
	}

	resultB := make(chan error, 1)
	go func() { resultB <- fixture.finalize(context.Background(), sessionB.ID) }()
	waitForFinalizerJob(t, fixture, sessionB.ID)

	if err := fixture.finalize(context.Background(), sessionC.ID); !errors.Is(err, ErrFinalizationBackpressure) {
		t.Fatalf("error=%v, want ErrFinalizationBackpressure", err)
	}

	fixture.releaseGets()
	for name, result := range map[string]<-chan error{"A": resultA, "B": resultB} {
		select {
		case err := <-result:
			if err != nil {
				t.Errorf("session %s: %v", name, err)
			}
		case <-time.After(time.Second):
			t.Errorf("session %s did not finish", name)
		}
	}
	if got := fixture.upload(t, sessionC.ID).State; got != UploadStateUploading {
		t.Fatalf("rejected session state=%s, want UPLOADING", got)
	}
}

func TestFinalizer_CloseDrainsQueuedJobs(t *testing.T) {
	fixture := newFinalizerFixture(t, 1, 1)
	contentA := []byte("shutdown session A")
	contentB := []byte("shutdown session B")
	contentC := []byte("shutdown session C")
	hashA := sha256.Sum256(contentA)
	hashB := sha256.Sum256(contentB)
	hashC := sha256.Sum256(contentC)
	sessionA := fixture.newUpload(t, "shutdown-a", contentA, hashA[:], int64(len(contentA)), int64(len(contentA)), true)
	sessionB := fixture.newUpload(t, "shutdown-b", contentB, hashB[:], int64(len(contentB)), int64(len(contentB)), true)
	sessionC := fixture.newUpload(t, "shutdown-c", contentC, hashC[:], int64(len(contentC)), int64(len(contentC)), true)
	fixture.blockGet(t, false)

	resultA := make(chan error, 1)
	go func() { resultA <- fixture.finalize(context.Background(), sessionA.ID) }()
	select {
	case <-fixture.getStarted:
	case <-time.After(time.Second):
		t.Fatal("first finalization did not start")
	}
	resultB := make(chan error, 1)
	go func() { resultB <- fixture.finalize(context.Background(), sessionB.ID) }()
	waitForFinalizerJob(t, fixture, sessionB.ID)

	closeDone := make(chan struct{})
	go func() {
		fixture.service.Close()
		close(closeDone)
	}()
	deadline := time.Now().Add(time.Second)
	for {
		fixture.service.mu.Lock()
		closed := fixture.service.closed
		fixture.service.mu.Unlock()
		if closed {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("finalizer did not stop admission")
		}
		time.Sleep(time.Millisecond)
	}
	if err := fixture.finalize(context.Background(), sessionC.ID); !errors.Is(err, ErrFinalizerClosed) {
		t.Fatalf("error=%v, want ErrFinalizerClosed", err)
	}
	select {
	case <-closeDone:
		t.Fatal("Close returned before accepted work was released")
	case <-time.After(20 * time.Millisecond):
	}

	fixture.releaseGets()
	for name, result := range map[string]<-chan error{"A": resultA, "B": resultB} {
		select {
		case err := <-result:
			if err != nil {
				t.Errorf("session %s: %v", name, err)
			}
		case <-time.After(time.Second):
			t.Errorf("session %s did not finish", name)
		}
	}
	select {
	case <-closeDone:
	case <-time.After(time.Second):
		t.Fatal("Close did not drain accepted jobs")
	}
	for _, session := range []UploadSession{sessionA, sessionB} {
		if got := fixture.upload(t, session.ID).State; got != UploadStateStaged {
			t.Errorf("session %s state=%s, want STAGED", session.ID, got)
		}
	}
}

func TestFinalizer_CloseWaitsForHashingJob(t *testing.T) {
	content := []byte("shutdown during hashing")
	digest := sha256.Sum256(content)
	fixture := newFinalizerTest(t, content, digest[:])
	started, unblock := fixture.blockStagingReads(t)
	result := make(chan error, 1)
	go func() { result <- fixture.finalize(context.Background(), fixture.sessionID) }()
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("finalizer did not begin hashing")
	}

	closeDone := make(chan struct{})
	go func() {
		fixture.service.Close()
		close(closeDone)
	}()
	select {
	case <-closeDone:
		t.Fatal("Close returned while an accepted hashing job was blocked")
	case <-time.After(20 * time.Millisecond):
	}
	unblock()

	select {
	case err := <-result:
		if err != nil {
			t.Fatalf("finalization: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("hashing job did not finish")
	}
	select {
	case <-closeDone:
	case <-time.After(time.Second):
		t.Fatal("Close did not wait for hashing job to finish")
	}
	if got := fixture.upload(t, fixture.sessionID).State; got != UploadStateStaged {
		t.Fatalf("state=%s, want STAGED", got)
	}
}
