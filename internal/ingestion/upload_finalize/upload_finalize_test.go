package upload_finalize

import (
	"context"
	"crypto/sha256"
	"errors"
	"sync"
	"testing"
	"time"

	. "github.com/ashrixlabs/magnetar/internal/ingestion"
	"github.com/ashrixlabs/magnetar/internal/storage/staging"
	"github.com/google/uuid"
)

type finalizerRepoStub struct {
	mu         sync.Mutex
	session    UploadSession
	staged     int
	rejected   int
	markErr    error
	getCalls   int
	getStarted chan struct{}
	getRelease chan struct{}
	getOnce    sync.Once
}

// ListStaged implements [ingestion.UploadRepository].
func (r *finalizerRepoStub) ListStaged(ctx context.Context, limit int) ([]UploadSession, error) {
	panic("unimplemented")
}

func (r *finalizerRepoStub) InitUpload(context.Context, InitUploadRequest, time.Time, time.Duration) (InitUploadResult, error) {
	return InitUploadResult{}, errors.New("unused")
}
func (r *finalizerRepoStub) AdvanceOffset(context.Context, AdvanceUploadOffsetParams, time.Time) error {
	return errors.New("unused")
}
func (r *finalizerRepoStub) GetForUpload(_ context.Context, p GetUploadSessionParams) (UploadSession, error) {
	r.mu.Lock()
	r.getCalls++
	started, release := r.getStarted, r.getRelease
	r.mu.Unlock()
	if started != nil {
		r.getOnce.Do(func() { close(started) })
	}
	if release != nil {
		<-release
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if p.AgentID != r.session.AgentID || p.SessionID != r.session.ID {
		return UploadSession{}, ErrUploadSessionNotFound
	}
	return r.session, nil
}
func (r *finalizerRepoStub) MarkStaged(_ context.Context, p MarkUploadStagedParams, _ time.Time) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.markErr != nil {
		return r.markErr
	}
	if p.AgentID != r.session.AgentID || p.SessionID != r.session.ID {
		return ErrUploadSessionNotFound
	}
	r.session.State = UploadStateStaged
	r.staged++
	return nil
}
func (r *finalizerRepoStub) MarkRejected(_ context.Context, p MarkUploadStagedParams, _ time.Time) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if p.AgentID != r.session.AgentID || p.SessionID != r.session.ID {
		return ErrUploadSessionNotFound
	}
	r.session.State = UploadStateRejected
	r.rejected++
	return nil
}

func newFinalizerTest(t *testing.T, content []byte, expected []byte) (*UploadFinalizeService, *finalizerRepoStub, string) {
	t.Helper()
	root := t.TempDir()
	store, err := staging.NewFilesystem(root)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	sessionID := uuid.NewString()
	if content != nil {
		f, err := store.Create(sessionID)
		if err != nil {
			t.Fatal(err)
		}
		if len(content) > 0 {
			if _, err := f.WriteAt(content, 0); err != nil {
				t.Fatal(err)
			}
		}
		if err := f.Sync(); err != nil {
			t.Fatal(err)
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
	}
	repo := &finalizerRepoStub{session: UploadSession{
		ID: sessionID, AgentID: "agent-1", ExpectedSize: int64(len(content)),
		ExpectedSHA256: expected, DurableOffset: int64(len(content)),
		State: UploadStateUploading, ExpiresAt: time.Now().Add(time.Hour),
	}}
	f, err := NewUploadFinalizeService(repo, store, 1, 2)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(f.Close)
	return f, repo, sessionID
}

func TestFinalizer_FinalizeUpload_VerifiesAndStages(t *testing.T) {
	content := []byte("magnetar finalization")
	digest := sha256.Sum256(content)
	f, repo, id := newFinalizerTest(t, content, digest[:])
	if err := f.FinalizeUpload(context.Background(), FinalizeUploadParams{AgentID: "agent-1", SessionID: id}); err != nil {
		t.Fatal(err)
	}
	if repo.session.State != UploadStateStaged || repo.staged != 1 {
		t.Fatalf("state=%s staged=%d", repo.session.State, repo.staged)
	}
}

func TestFinalizer_FinalizeUpload_RejectsHashMismatch(t *testing.T) {
	content := []byte("actual bytes")
	wrong := sha256.Sum256([]byte("different bytes"))
	f, repo, id := newFinalizerTest(t, content, wrong[:])
	err := f.FinalizeUpload(context.Background(), FinalizeUploadParams{AgentID: "agent-1", SessionID: id})
	if !errors.Is(err, ErrUploadIntegrityMismatch) {
		t.Fatalf("error=%v, want integrity mismatch", err)
	}
	if repo.session.State != UploadStateRejected || repo.rejected != 1 {
		t.Fatalf("state=%s rejected=%d", repo.session.State, repo.rejected)
	}
}

func TestFinalizer_FinalizeUpload_RejectsIncomplete(t *testing.T) {
	content := []byte("some bytes")
	digest := sha256.Sum256(content)
	f, repo, id := newFinalizerTest(t, content, digest[:])
	repo.session.DurableOffset--
	err := f.FinalizeUpload(context.Background(), FinalizeUploadParams{AgentID: "agent-1", SessionID: id})
	if !errors.Is(err, ErrUploadIncomplete) {
		t.Fatalf("error=%v, want incomplete", err)
	}
	if repo.staged != 0 {
		t.Fatal("incomplete upload must not become STAGED")
	}
}

func TestFinalizer_FinalizeUpload_RejectsMissingStaging(t *testing.T) {
	digest := sha256.Sum256([]byte("missing"))
	f, repo, id := newFinalizerTest(t, nil, digest[:])
	repo.session.ExpectedSize = 7
	repo.session.DurableOffset = 7
	err := f.FinalizeUpload(context.Background(), FinalizeUploadParams{AgentID: "agent-1", SessionID: id})
	if !errors.Is(err, ErrStagingRecoveryRequired) {
		t.Fatalf("error=%v, want recovery required", err)
	}
}

func TestFinalizer_FinalizeUpload_RejectsWrongFileSize(t *testing.T) {
	content := []byte("actual")
	digest := sha256.Sum256(content)
	f, repo, id := newFinalizerTest(t, content, digest[:])
	repo.session.ExpectedSize++
	repo.session.DurableOffset++
	err := f.FinalizeUpload(context.Background(), FinalizeUploadParams{AgentID: "agent-1", SessionID: id})
	if !errors.Is(err, ErrStagingRecoveryRequired) {
		t.Fatalf("error=%v, want recovery required", err)
	}
}

func TestFinalizer_FinalizeUpload_AlreadyStagedIsIdempotent(t *testing.T) {
	content := []byte("already staged")
	digest := sha256.Sum256(content)
	f, repo, id := newFinalizerTest(t, content, digest[:])
	repo.session.State = UploadStateStaged
	if err := f.FinalizeUpload(context.Background(), FinalizeUploadParams{AgentID: "agent-1", SessionID: id}); err != nil {
		t.Fatal(err)
	}
	if repo.staged != 0 {
		t.Fatal("already staged session must not be transitioned again")
	}
}

func TestFinalizer_FinalizeUpload_CallerCancellationDoesNotCancelAcceptedJob(t *testing.T) {
	content := []byte("accepted work")
	digest := sha256.Sum256(content)
	f, repo, id := newFinalizerTest(t, content, digest[:])
	repo.getStarted = make(chan struct{})
	repo.getRelease = make(chan struct{})

	ctx, cancel := context.WithCancel(context.Background())
	firstResult := make(chan error, 1)
	go func() {
		firstResult <- f.FinalizeUpload(ctx, FinalizeUploadParams{AgentID: "agent-1", SessionID: id})
	}()
	<-repo.getStarted
	cancel()
	if err := <-firstResult; !errors.Is(err, context.Canceled) {
		t.Fatalf("first caller error=%v, want context canceled", err)
	}

	secondResult := make(chan error, 1)
	go func() {
		secondResult <- f.FinalizeUpload(context.Background(), FinalizeUploadParams{AgentID: "agent-1", SessionID: id})
	}()
	deadline := time.Now().Add(time.Second)
	for {
		f.mu.Lock()
		job := f.inFlight["agent-1:"+id]
		joined := job != nil && job.waiters == 1
		f.mu.Unlock()
		if joined {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("retry did not join accepted finalization")
		}
		time.Sleep(time.Millisecond)
	}
	close(repo.getRelease)
	if err := <-secondResult; err != nil {
		t.Fatal(err)
	}
	if repo.session.State != UploadStateStaged {
		t.Fatalf("state=%s", repo.session.State)
	}
}

func TestFinalizer_FinalizeUpload_AlreadyCommittedIsIdempotent(t *testing.T) {
	content := []byte("already committed")
	digest := sha256.Sum256(content)
	f, repo, id := newFinalizerTest(t, content, digest[:])
	repo.session.State = UploadStateCommitted
	if err := f.FinalizeUpload(context.Background(), FinalizeUploadParams{AgentID: "agent-1", SessionID: id}); err != nil {
		t.Fatal(err)
	}
	if repo.staged != 0 {
		t.Fatal("committed session must not be transitioned")
	}
}

func TestFinalizer_EmptyFile(t *testing.T) {
	digest := sha256.Sum256(nil)
	f, repo, id := newFinalizerTest(t, nil, digest[:])
	if err := f.FinalizeUpload(context.Background(), FinalizeUploadParams{AgentID: "agent-1", SessionID: id}); err != nil {
		t.Fatal(err)
	}
	if repo.session.State != UploadStateStaged {
		t.Fatalf("state=%s", repo.session.State)
	}
}

func TestFinalizer_FinalizeUpload_CoalescesSameSession(t *testing.T) {
	content := []byte("coalesced finalization")
	digest := sha256.Sum256(content)
	f, repo, id := newFinalizerTest(t, content, digest[:])
	repo.getStarted = make(chan struct{})
	repo.getRelease = make(chan struct{})

	results := make(chan error, 2)
	params := FinalizeUploadParams{AgentID: "agent-1", SessionID: id}
	go func() { results <- f.FinalizeUpload(context.Background(), params) }()
	<-repo.getStarted
	go func() { results <- f.FinalizeUpload(context.Background(), params) }()
	deadline := time.Now().Add(time.Second)
	for {
		f.mu.Lock()
		job := f.inFlight["agent-1:"+id]
		joined := job != nil && job.waiters == 1
		f.mu.Unlock()
		if joined {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("second caller did not join in-flight finalization")
		}
		time.Sleep(time.Millisecond)
	}
	close(repo.getRelease)

	for i := 0; i < 2; i++ {
		if err := <-results; err != nil {
			t.Fatal(err)
		}
	}
	if repo.getCalls != 1 {
		t.Fatalf("repository GetForUpload calls=%d, want 1", repo.getCalls)
	}
	if repo.staged != 1 {
		t.Fatalf("MarkStaged calls=%d, want 1", repo.staged)
	}
}

type parallelFinalizerRepo struct {
	mu sync.Mutex

	sessions map[string]UploadSession

	active    int
	maxActive int

	twoStarted chan struct{}
	release    chan struct{}
	twoOnce    sync.Once
}

// ListStaged implements [ingestion.UploadRepository].
func (r *parallelFinalizerRepo) ListStaged(ctx context.Context, limit int) ([]UploadSession, error) {
	panic("unimplemented")
}

func (r *parallelFinalizerRepo) InitUpload(
	context.Context,
	InitUploadRequest,
	time.Time,
	time.Duration,
) (InitUploadResult, error) {
	return InitUploadResult{}, errors.New("unused")
}

func (r *parallelFinalizerRepo) AdvanceOffset(
	context.Context,
	AdvanceUploadOffsetParams,
	time.Time,
) error {
	return errors.New("unused")
}

func (r *parallelFinalizerRepo) GetForUpload(
	_ context.Context,
	params GetUploadSessionParams,
) (UploadSession, error) {
	r.mu.Lock()

	session, ok := r.sessions[params.SessionID]
	if !ok || session.AgentID != params.AgentID {
		r.mu.Unlock()
		return UploadSession{}, ErrUploadSessionNotFound
	}

	r.active++
	if r.active > r.maxActive {
		r.maxActive = r.active
	}

	if r.active >= 2 {
		r.twoOnce.Do(func() {
			close(r.twoStarted)
		})
	}

	r.mu.Unlock()

	// Hold this worker until another worker enters GetForUpload.
	<-r.release

	r.mu.Lock()
	r.active--
	r.mu.Unlock()

	return session, nil
}

func (r *parallelFinalizerRepo) MarkStaged(
	_ context.Context,
	params MarkUploadStagedParams,
	_ time.Time,
) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	session, ok := r.sessions[params.SessionID]
	if !ok || session.AgentID != params.AgentID {
		return ErrUploadSessionNotFound
	}

	session.State = UploadStateStaged
	r.sessions[params.SessionID] = session

	return nil
}

func (r *parallelFinalizerRepo) MarkRejected(
	_ context.Context,
	params MarkUploadStagedParams,
	_ time.Time,
) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	session, ok := r.sessions[params.SessionID]
	if !ok || session.AgentID != params.AgentID {
		return ErrUploadSessionNotFound
	}

	session.State = UploadStateRejected
	r.sessions[params.SessionID] = session

	return nil
}

func TestFinalizer_TwoWorkersProcessDifferentSessionsConcurrently(
	t *testing.T,
) {
	store, err := staging.NewFilesystem(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = store.Close()
	})

	contentA := []byte("first file")
	contentB := []byte("second file")

	idA := uuid.NewString()
	idB := uuid.NewString()

	writeStagingFile := func(id string, content []byte) {
		t.Helper()

		file, err := store.Create(id)
		if err != nil {
			t.Fatal(err)
		}

		if _, err := file.WriteAt(content, 0); err != nil {
			_ = file.Close()
			t.Fatal(err)
		}

		if err := file.Sync(); err != nil {
			_ = file.Close()
			t.Fatal(err)
		}

		if err := file.Close(); err != nil {
			t.Fatal(err)
		}
	}

	writeStagingFile(idA, contentA)
	writeStagingFile(idB, contentB)

	hashA := sha256.Sum256(contentA)
	hashB := sha256.Sum256(contentB)

	now := time.Now()

	repo := &parallelFinalizerRepo{
		sessions: map[string]UploadSession{
			idA: {
				ID:             idA,
				AgentID:        "agent-1",
				ExpectedSize:   int64(len(contentA)),
				ExpectedSHA256: hashA[:],
				DurableOffset:  int64(len(contentA)),
				State:          UploadStateUploading,
				ExpiresAt:      now.Add(time.Hour),
			},
			idB: {
				ID:             idB,
				AgentID:        "agent-1",
				ExpectedSize:   int64(len(contentB)),
				ExpectedSHA256: hashB[:],
				DurableOffset:  int64(len(contentB)),
				State:          UploadStateUploading,
				ExpiresAt:      now.Add(time.Hour),
			},
		},
		twoStarted: make(chan struct{}),
		release:    make(chan struct{}),
	}

	finalizer, err := NewUploadFinalizeService(repo, store, 2, 2)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(finalizer.Close)

	results := make(chan error, 2)

	go func() {
		results <- finalizer.FinalizeUpload(
			context.Background(),
			FinalizeUploadParams{
				AgentID:   "agent-1",
				SessionID: idA,
			},
		)
	}()

	go func() {
		results <- finalizer.FinalizeUpload(
			context.Background(),
			FinalizeUploadParams{
				AgentID:   "agent-1",
				SessionID: idB,
			},
		)
	}()

	select {
	case <-repo.twoStarted:
		// Both workers entered repository access concurrently.
	case <-time.After(2 * time.Second):
		close(repo.release)
		t.Fatal("two finalization jobs did not execute concurrently")
	}

	close(repo.release)

	for i := 0; i < 2; i++ {
		if err := <-results; err != nil {
			t.Fatalf("finalization failed: %v", err)
		}
	}

	repo.mu.Lock()
	defer repo.mu.Unlock()

	if repo.maxActive < 2 {
		t.Fatalf(
			"maximum concurrent workers = %d, want at least 2",
			repo.maxActive,
		)
	}

	if repo.sessions[idA].State != UploadStateStaged {
		t.Errorf("session A state = %s, want STAGED", repo.sessions[idA].State)
	}

	if repo.sessions[idB].State != UploadStateStaged {
		t.Errorf("session B state = %s, want STAGED", repo.sessions[idB].State)
	}
}
