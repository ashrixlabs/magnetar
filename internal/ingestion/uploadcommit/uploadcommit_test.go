package uploadcommit

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	. "github.com/ashrixlabs/magnetar/internal/ingestion"
	"github.com/ashrixlabs/magnetar/internal/storage/s3"
	"github.com/ashrixlabs/magnetar/internal/storage/staging"
)

type fakeCommitRepo struct {
	mu sync.Mutex

	commits     []CommitVersionParams
	commitErr   error
	commitCalls int
}

// RecordPromotionFailure implements [stagedUploadRepository].
func (r *fakeCommitRepo) RecordPromotionFailure(ctx context.Context, params RecordPromotionFailureParams, now time.Time) error {
	return nil
}

// ListByPath implements [IngestedVersionRepository].
func (r *fakeCommitRepo) ListByPath(ctx context.Context, sourceID string, relativePath string, limit int) ([]IngestedVersion, error) {
	return nil, nil
}

func (r *fakeCommitRepo) ListStaged(context.Context, time.Time, int) ([]UploadSession, error) {
	return nil, nil
}

func (r *fakeCommitRepo) GetLatest(context.Context, string, string) (IngestedVersion, error) {
	return IngestedVersion{}, nil
}

func (r *fakeCommitRepo) Commit(
	_ context.Context,
	params CommitVersionParams,
) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.commitCalls++

	if r.commitErr != nil {
		return r.commitErr
	}

	r.commits = append(r.commits, params)
	return nil
}

func (r *fakeCommitRepo) snapshot() ([]CommitVersionParams, int) {
	r.mu.Lock()
	defer r.mu.Unlock()

	return append([]CommitVersionParams(nil), r.commits...), r.commitCalls
}

type fakeStagingStorage struct {
	dir string
}

// Close implements [staging.Storage].
func (s *fakeStagingStorage) Close() error {
	return nil
}

// Create implements [staging.Storage].
func (s *fakeStagingStorage) Create(sessionID string) (staging.File, error) {
	return nil, nil
}

// Remove implements [staging.Storage].
func (s *fakeStagingStorage) Remove(sessionID string) error {
	return nil
}

// TotalSize implements [staging.Storage].
func (s *fakeStagingStorage) TotalSize() (int64, error) {
	return 0, nil
}

func newFakeStagingStorage(t *testing.T, content []byte) *fakeStagingStorage {
	t.Helper()

	dir := t.TempDir()

	path := filepath.Join(dir, "session-1")

	if err := os.WriteFile(path, content, 0600); err != nil {
		t.Fatalf("write staging file: %v", err)
	}

	return &fakeStagingStorage{dir: dir}
}

func (s *fakeStagingStorage) Open(sessionID string) (staging.File, error) {
	return os.OpenFile(
		filepath.Join(s.dir, sessionID),
		os.O_RDWR,
		0,
	)
}

type fakeObjectStore struct {
	mu sync.Mutex

	objects map[string][]byte

	putCalls    int
	verifyCalls int

	putErr    error
	verifyErr error

	releaseOnce sync.Once

	verifyEntered chan struct{}
	releaseVerify chan struct{}
	blockVerify   bool
}

func newFakeObjectStore() *fakeObjectStore {
	return &fakeObjectStore{
		objects: make(map[string][]byte),
	}
}

func (s *fakeObjectStore) Verify(
	ctx context.Context,
	key string,
	expectedHash []byte,
	size int64,
) (bool, error) {
	s.mu.Lock()
	s.verifyCalls++
	block := s.blockVerify
	entered := s.verifyEntered
	release := s.releaseVerify
	verifyErr := s.verifyErr
	content, exists := s.objects[key]
	content = append([]byte(nil), content...)
	s.mu.Unlock()

	if block {
		select {
		case entered <- struct{}{}:
		default:
		}

		select {
		case <-release:
		case <-ctx.Done():
			return false, ctx.Err()
		}
	}

	if verifyErr != nil {
		return false, verifyErr
	}

	if !exists {
		return false, nil
	}

	if int64(len(content)) != size {
		return false, errors.New("remote object size mismatch")
	}

	actual := sha256.Sum256(content)
	if !bytes.Equal(actual[:], expectedHash) {
		return false, errors.New("remote object SHA-256 mismatch")
	}

	return true, nil
}

func (s *fakeObjectStore) Put(
	ctx context.Context,
	key string,
	reader io.Reader,
	size int64,
	hash []byte,
) (s3.ObjectInfo, error) {
	if err := ctx.Err(); err != nil {
		return s3.ObjectInfo{}, err
	}

	s.mu.Lock()
	s.putCalls++
	putErr := s.putErr
	s.mu.Unlock()

	if putErr != nil {
		return s3.ObjectInfo{}, putErr
	}

	content, err := io.ReadAll(reader)
	if err != nil {
		return s3.ObjectInfo{}, err
	}

	if int64(len(content)) != size {
		return s3.ObjectInfo{}, fmt.Errorf("uploaded size mismatch: expected %d, got %d", size, len(content))
	}

	s.mu.Lock()
	s.objects[key] = content
	s.mu.Unlock()

	return s3.ObjectInfo{}, nil
}

func (s *fakeObjectStore) seed(key string, content []byte) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.objects[key] = append([]byte(nil), content...)
}

func (s *fakeObjectStore) counts() (int, int) {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.putCalls, s.verifyCalls
}

func (s *fakeObjectStore) releaseVerification() {
	s.releaseOnce.Do(func() {
		close(s.releaseVerify)
	})
}

func newCommitServiceTest(t *testing.T) (
	*UploadCommitService,
	*fakeCommitRepo,
	*fakeObjectStore,
	UploadSession,
	[]byte,
) {
	t.Helper()

	content := []byte("magnetar promotion service test content")
	hash := sha256.Sum256(content)

	upload := UploadSession{
		ID:                    "session-1",
		AgentID:               "agent-1",
		SourceID:              "source-1",
		RelativePath:          "reports/report.pdf",
		ObservationGeneration: 1,
		ExpectedSize:          int64(len(content)),
		ExpectedSHA256:        hash[:],
		SourceMTimeNs:         1000,
		SourceCTimeNs:         2000,
		StagingKey:            "staging/session-1",
	}

	repo := &fakeCommitRepo{}
	objects := newFakeObjectStore()
	storage := newFakeStagingStorage(t, content)

	service, err := NewUploadCommitService(
		context.Background(),
		repo,
		repo,
		storage,
		objects,
		2,
		10,
		SchedulerConfig{
			BatchSize:     1,
			ScanInterval:  1,
			RetryInterval: 1,
		},
	)
	if err != nil {
		t.Fatalf("create promotion service: %v", err)
	}

	t.Cleanup(service.Close)

	return service, repo, objects, upload, content
}

func TestService_Promote_Success(t *testing.T) {
	service, repo, objects, upload, content := newCommitServiceTest(t)

	if err := service.Commit(context.Background(), upload); err != nil {
		t.Fatalf("promote: %v", err)
	}

	commits, commitCalls := repo.snapshot()
	if commitCalls != 1 || len(commits) != 1 {
		t.Fatalf("expected one commit, calls=%d commits=%d", commitCalls, len(commits))
	}

	key, err := s3.ObjectKey(upload.ExpectedSHA256)
	if err != nil {
		t.Fatal(err)
	}

	objects.mu.Lock()
	stored := append([]byte(nil), objects.objects[key]...)
	objects.mu.Unlock()

	if !bytes.Equal(stored, content) {
		t.Fatal("stored object content does not match staging content")
	}

	if commits[0].ObjectKey != key {
		t.Fatalf("unexpected object key: %s", commits[0].ObjectKey)
	}

	if !bytes.Equal(commits[0].ContentSHA256, upload.ExpectedSHA256) {
		t.Fatal("committed hash does not match expected hash")
	}

	putCalls, _ := objects.counts()
	if putCalls != 1 {
		t.Fatalf("expected one object upload, got %d", putCalls)
	}
}

func TestService_Promote_ExistingObject(t *testing.T) {
	service, repo, objects, upload, content := newCommitServiceTest(t)

	key, err := s3.ObjectKey(upload.ExpectedSHA256)
	if err != nil {
		t.Fatal(err)
	}

	objects.seed(key, content)

	if err := service.Commit(context.Background(), upload); err != nil {
		t.Fatalf("promote existing object: %v", err)
	}

	putCalls, _ := objects.counts()
	if putCalls != 0 {
		t.Fatalf("expected no upload for existing object, got %d", putCalls)
	}

	commits, _ := repo.snapshot()
	if len(commits) != 1 {
		t.Fatalf("expected one commit, got %d", len(commits))
	}
}

func TestService_Promote_ExistingCorruptObject(t *testing.T) {
	service, repo, objects, upload, _ := newCommitServiceTest(t)

	key, err := s3.ObjectKey(upload.ExpectedSHA256)
	if err != nil {
		t.Fatal(err)
	}

	objects.seed(key, []byte("incorrect object content"))

	err = service.Commit(context.Background(), upload)
	if err == nil {
		t.Fatal("expected corrupt object verification error")
	}

	commits, _ := repo.snapshot()
	if len(commits) != 0 {
		t.Fatalf("expected no commit, got %d", len(commits))
	}

	putCalls, _ := objects.counts()
	if putCalls != 0 {
		t.Fatalf("corrupt object must not be overwritten; got %d uploads", putCalls)
	}
}

func TestService_Promote_UploadFailure(t *testing.T) {
	service, repo, objects, upload, _ := newCommitServiceTest(t)

	objects.mu.Lock()
	objects.putErr = errors.New("simulated S3 failure")
	objects.mu.Unlock()

	err := service.Commit(context.Background(), upload)
	if err == nil {
		t.Fatal("expected upload failure")
	}

	commits, _ := repo.snapshot()
	if len(commits) != 0 {
		t.Fatalf("expected no commit, got %d", len(commits))
	}
}

func TestService_Promote_DatabaseFailureThenRetry(t *testing.T) {
	service, repo, objects, upload, _ := newCommitServiceTest(t)

	repo.mu.Lock()
	repo.commitErr = errors.New("simulated database failure")
	repo.mu.Unlock()

	err := service.Commit(context.Background(), upload)
	if err == nil {
		t.Fatal("expected database failure")
	}

	key, err := s3.ObjectKey(upload.ExpectedSHA256)
	if err != nil {
		t.Fatal(err)
	}

	// S3 succeeded even though the database transaction failed.
	objects.mu.Lock()
	_, exists := objects.objects[key]
	objects.mu.Unlock()

	if !exists {
		t.Fatal("expected object to remain in object storage")
	}

	repo.mu.Lock()
	repo.commitErr = nil
	repo.mu.Unlock()

	// A later retry must verify the existing object and commit
	// without uploading the object a second time.
	if err := service.Commit(context.Background(), upload); err != nil {
		t.Fatalf("retry promotion: %v", err)
	}

	putCalls, _ := objects.counts()
	if putCalls != 1 {
		t.Fatalf("expected one upload across retry, got %d", putCalls)
	}

	commits, commitCalls := repo.snapshot()
	if commitCalls != 2 {
		t.Fatalf("expected two commit attempts, got %d", commitCalls)
	}
	if len(commits) != 1 {
		t.Fatalf("expected one successful commit, got %d", len(commits))
	}
}

func TestService_Promote_CallerCancellationDoesNotCancelJob(t *testing.T) {
	service, repo, _, upload, _ := newCommitServiceTest(t)

	objects := service.objectStore.(*fakeObjectStore)
	objects.mu.Lock()
	objects.blockVerify = true
	objects.verifyEntered = make(chan struct{}, 1)
	objects.releaseVerify = make(chan struct{})
	objects.mu.Unlock()

	ctx, cancel := context.WithCancel(context.Background())

	result := make(chan error, 1)
	go func() {
		result <- service.Commit(ctx, upload)
	}()

	select {
	case <-objects.verifyEntered:
	case <-time.After(3 * time.Second):
		t.Fatal("worker did not start verification")
	}

	cancel()

	select {
	case err := <-result:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled, got %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("caller did not return after cancellation")
	}

	close(objects.releaseVerify)

	deadline := time.After(3 * time.Second)
	for {
		commits, _ := repo.snapshot()
		if len(commits) == 1 {
			break
		}

		select {
		case <-deadline:
			t.Fatal("accepted job did not finish after caller cancellation")
		case <-time.After(10 * time.Millisecond):
		}
	}
}

func TestService_Promote_DuplicateRequestsCoalesce(t *testing.T) {
	service, repo, objects, upload, _ := newCommitServiceTest(t)

	objects.mu.Lock()
	objects.blockVerify = true
	objects.verifyEntered = make(chan struct{}, 1)
	objects.releaseVerify = make(chan struct{})
	objects.mu.Unlock()

	const callers = 5

	results := make(chan error, callers)

	for i := 0; i < callers; i++ {
		go func() {
			results <- service.Commit(context.Background(), upload)
		}()
	}

	select {
	case <-objects.verifyEntered:
	case <-time.After(3 * time.Second):
		t.Fatal("worker did not start")
	}

	// Give the remaining callers time to join the in-flight job.
	time.Sleep(50 * time.Millisecond)

	close(objects.releaseVerify)

	for i := 0; i < callers; i++ {
		select {
		case err := <-results:
			if err != nil {
				t.Errorf("caller %d: %v", i, err)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("caller did not receive job result")
		}
	}

	putCalls, _ := objects.counts()
	if putCalls != 1 {
		t.Fatalf("expected one upload, got %d", putCalls)
	}

	commits, commitCalls := repo.snapshot()
	if commitCalls != 1 || len(commits) != 1 {
		t.Fatalf("expected one commit, calls=%d commits=%d", commitCalls, len(commits))
	}
}

func TestService_Promote_QueueFull(t *testing.T) {
	contentA := []byte("session A")
	contentB := []byte("session B")
	contentC := []byte("session C")

	dir := t.TempDir()

	writeStagedFile := func(id string, content []byte) {
		t.Helper()
		if err := os.WriteFile(
			filepath.Join(dir, id),
			content,
			0600,
		); err != nil {
			t.Fatalf("write staged file %s: %v", id, err)
		}
	}

	writeStagedFile("session-a", contentA)
	writeStagedFile("session-b", contentB)
	writeStagedFile("session-c", contentC)

	repo := &fakeCommitRepo{}
	objects := newFakeObjectStore()

	objects.blockVerify = true
	objects.verifyEntered = make(chan struct{}, 1)
	objects.releaseVerify = make(chan struct{})

	service, err := NewUploadCommitService(
		context.Background(),
		repo,
		repo,
		&fakeStagingStorage{dir: dir},
		objects,
		1, // One worker.
		1, // One queue slot.
		SchedulerConfig{
			BatchSize:     1,
			ScanInterval:  1,
			RetryInterval: 1,
		},
	)
	if err != nil {
		t.Fatalf("create service: %v", err)
	}
	defer func() {
		objects.releaseVerification()
		service.Close()
	}()

	makeUpload := func(id string, content []byte) UploadSession {
		hash := sha256.Sum256(content)

		return UploadSession{
			ID:                    id,
			AgentID:               "agent-1",
			SourceID:              "source-1",
			RelativePath:          id + ".bin",
			ObservationGeneration: 1,
			ExpectedSize:          int64(len(content)),
			ExpectedSHA256:        hash[:],
			SourceMTimeNs:         1000,
			SourceCTimeNs:         2000,
			StagingKey:            "staging/" + id,
		}
	}

	uploadA := makeUpload("session-a", contentA)
	uploadB := makeUpload("session-b", contentB)
	uploadC := makeUpload("session-c", contentC)

	resultA := make(chan error, 1)

	go func() {
		resultA <- service.Commit(context.Background(), uploadA)
	}()

	// Wait until A occupies the only worker.
	select {
	case <-objects.verifyEntered:
	case <-time.After(3 * time.Second):
		t.Fatal("session A did not reach object verification")
	}

	// B must be admitted into the one available queue slot.
	resultB := make(chan error, 1)

	go func() {
		resultB <- service.Commit(context.Background(), uploadB)
	}()

	// Wait until B is registered as in-flight. This avoids racing
	// the third submission against B's admission.
	deadline := time.After(3 * time.Second)

	for {
		service.mu.Lock()
		queued := service.inFlight["session-b"] != nil
		service.mu.Unlock()

		if queued {
			break
		}

		select {
		case <-deadline:
			t.Fatal("session B was not admitted")
		case <-time.After(time.Millisecond):
		}
	}

	// C must be rejected because A is executing and B is queued.
	err = service.Commit(context.Background(), uploadC)
	if !errors.Is(err, ErrPromotionQueueFull) {
		t.Fatalf("expected ErrPromotionQueueFull, got %v", err)
	}

	// Release A. Both accepted jobs should now finish.
	objects.releaseVerification()

	for name, result := range map[string]<-chan error{
		"A": resultA,
		"B": resultB,
	} {
		select {
		case err := <-result:
			if err != nil {
				t.Errorf("session %s failed: %v", name, err)
			}
		case <-time.After(3 * time.Second):
			t.Errorf("session %s did not finish", name)
		}
	}

	commits, _ := repo.snapshot()

	if len(commits) != 2 {
		t.Fatalf("expected 2 committed sessions, got %d", len(commits))
	}

	for _, commit := range commits {
		if commit.SessionID == "session-c" {
			t.Fatal("rejected session C was unexpectedly committed")
		}
	}
}
