package uploadcommit

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"sync"
	"testing"
	"time"

	. "github.com/ashrixlabs/magnetar/internal/ingestion"
	"github.com/ashrixlabs/magnetar/internal/repository"
	"github.com/ashrixlabs/magnetar/internal/storage/s3"
	"github.com/ashrixlabs/magnetar/internal/testutil"
	"github.com/google/uuid"
)

type commitFixture struct {
	db          testutil.TestDB
	staging     *testutil.Staging
	objectStore *testutil.ObjectStore
	decorated   *testutil.DecoratedRepositories
	objects     *testutil.ObjectStoreDecorator
	service     *UploadCommitService
	agentID     string
	sourceID    string

	mu                sync.Mutex
	uploadedKeys      map[string]struct{}
	putCalls          int
	verifyCalls       int
	commitCalls       int
	commitErr         error
	verifyEntered     chan struct{}
	releaseVerify     chan struct{}
	releaseVerifyOnce sync.Once
}

func (f *commitFixture) sessionState(t *testing.T, upload UploadSession) UploadState {
	t.Helper()
	session, err := f.db.Repositories().UploadSessions.GetForUpload(context.Background(), GetUploadSessionParams{
		AgentID:   upload.AgentID,
		SessionID: upload.ID,
	})
	if err != nil {
		t.Fatalf("load upload session state: %v", err)
	}
	return session.State
}

func newCommitFixture(t *testing.T, workerCount, queueSize int) *commitFixture {
	t.Helper()

	objectStore := testutil.NewObjectStore(t)
	db := testutil.NewTestDB(t)
	staging := testutil.NewStaging(t)
	agent := db.SeedAgent(t, "upload-commit-agent")
	source := db.SeedSource(t, agent.ID, 1<<30)
	decorated := db.Decorated()
	fixture := &commitFixture{
		db:           db,
		staging:      staging,
		objectStore:  objectStore,
		decorated:    decorated,
		objects:      objectStore.Decorator(),
		agentID:      agent.ID,
		sourceID:     source.ID,
		uploadedKeys: make(map[string]struct{}),
	}

	fixture.objects.PutFn = func(ctx context.Context, key string, body io.Reader, size int64, hash []byte) (s3.ObjectInfo, error) {
		fixture.mu.Lock()
		fixture.putCalls++
		fixture.uploadedKeys[key] = struct{}{}
		fixture.mu.Unlock()
		return objectStore.Store.Put(ctx, key, body, size, hash)
	}
	fixture.objects.VerifyFn = func(ctx context.Context, key string, hash []byte, size int64) (bool, error) {
		fixture.mu.Lock()
		fixture.verifyCalls++
		entered := fixture.verifyEntered
		release := fixture.releaseVerify
		fixture.mu.Unlock()

		if release != nil {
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
		return objectStore.Store.Verify(ctx, key, hash, size)
	}
	decorated.Versions.CommitFn = func(ctx context.Context, params CommitVersionParams) error {
		fixture.mu.Lock()
		fixture.commitCalls++
		commitErr := fixture.commitErr
		fixture.mu.Unlock()
		if commitErr != nil {
			return commitErr
		}
		return db.Repositories().Versions.Commit(ctx, params)
	}

	service, err := NewUploadCommitService(
		context.Background(),
		decorated.Repositories().Versions,
		decorated.Repositories().UploadSessions,
		staging.FS,
		fixture.objects,
		workerCount,
		queueSize,
		SchedulerConfig{
			BatchSize:     1,
			ScanInterval:  time.Hour,
			RetryInterval: time.Hour,
		},
	)
	if err != nil {
		t.Fatalf("create upload commit service: %v", err)
	}
	fixture.service = service

	t.Cleanup(func() {
		fixture.mu.Lock()
		keys := make([]string, 0, len(fixture.uploadedKeys))
		for key := range fixture.uploadedKeys {
			keys = append(keys, key)
		}
		fixture.mu.Unlock()
		for _, key := range keys {
			if err := objectStore.Store.Delete(context.Background(), key); err != nil {
				t.Errorf("delete uploaded test object %q: %v", key, err)
			}
		}
	})
	t.Cleanup(func() {
		fixture.unblockVerification()
		service.Close()
	})

	return fixture
}

func (f *commitFixture) newUpload(t *testing.T, name string, content []byte) UploadSession {
	return f.newUploadForSource(t, f.sourceID, name, content)
}

func (f *commitFixture) newUploadForSource(t *testing.T, sourceID, name string, content []byte) UploadSession {
	t.Helper()

	now := time.Now().UTC()
	hash := sha256.Sum256(content)
	result, err := f.db.Repositories().UploadSessions.InitUpload(
		context.Background(),
		InitUploadRequest{
			AgentID:               f.agentID,
			SourceID:              sourceID,
			RelativePath:          "reports/" + name + ".bin",
			ObservationGeneration: 1,
			ExpectedSize:          int64(len(content)),
			ExpectedSHA256:        hash[:],
			SourceMtimeNS:         1000,
			SourceCtimeNS:         2000,
		},
		now,
		time.Hour,
	)
	if err != nil {
		t.Fatalf("initialize upload %q: %v", name, err)
	}
	if result.Disposition != InitUploadNewSession || result.Session == nil {
		t.Fatalf("initialize upload %q returned %+v, want a new session", name, result)
	}

	file, err := f.staging.FS.Create(result.Session.ID)
	if err != nil {
		t.Fatalf("create staging file for %q: %v", name, err)
	}
	written, writeErr := file.WriteAt(content, 0)
	if writeErr == nil && written != len(content) {
		writeErr = io.ErrShortWrite
	}
	if writeErr == nil {
		writeErr = file.Sync()
	}
	closeErr := file.Close()
	if err := errors.Join(writeErr, closeErr); err != nil {
		t.Fatalf("write staging file for %q: %v", name, err)
	}

	if err := f.db.Repositories().UploadSessions.AdvanceOffset(
		context.Background(),
		AdvanceUploadOffsetParams{
			AgentID:        f.agentID,
			SessionID:      result.Session.ID,
			NewOffset:      int64(len(content)),
			ExpectedOffset: 0,
		},
		now,
	); err != nil {
		t.Fatalf("advance upload offset for %q: %v", name, err)
	}
	if err := f.db.Repositories().UploadSessions.MarkStaged(
		context.Background(),
		MarkUploadStagedParams{
			AgentID:        f.agentID,
			SessionID:      result.Session.ID,
			ExpectedSHA256: hash[:],
		},
		now,
	); err != nil {
		t.Fatalf("mark upload %q staged: %v", name, err)
	}

	session, err := f.db.Repositories().UploadSessions.GetForUpload(context.Background(), GetUploadSessionParams{
		AgentID:   f.agentID,
		SessionID: result.Session.ID,
	})
	if err != nil {
		t.Fatalf("load staged upload %q: %v", name, err)
	}
	return session
}

func uniqueContent(t *testing.T, label string) []byte {
	t.Helper()
	return []byte(label + ":" + uuid.NewString())
}

func (f *commitFixture) blockVerification() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.verifyEntered = make(chan struct{}, 1)
	f.releaseVerify = make(chan struct{})
}

func (f *commitFixture) unblockVerification() {
	f.mu.Lock()
	release := f.releaseVerify
	f.mu.Unlock()
	if release != nil {
		f.releaseVerifyOnce.Do(func() {
			close(release)
		})
	}
}

func (f *commitFixture) setCommitError(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.commitErr = err
}

func (f *commitFixture) objectCounts() (int, int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.putCalls, f.verifyCalls
}

func (f *commitFixture) commitCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.commitCalls
}

func (f *commitFixture) assertNoCommittedVersion(t *testing.T, upload UploadSession) {
	t.Helper()
	_, err := f.db.Repositories().Versions.GetLatest(context.Background(), upload.SourceID, upload.RelativePath)
	if !errors.Is(err, repository.ErrNotFound) {
		t.Fatalf("GetLatest error = %v, want repository.ErrNotFound", err)
	}
}

func (f *commitFixture) committedVersion(t *testing.T, upload UploadSession) IngestedVersion {
	t.Helper()
	version, err := f.db.Repositories().Versions.GetLatest(context.Background(), upload.SourceID, upload.RelativePath)
	if err != nil {
		t.Fatalf("load committed version: %v", err)
	}
	return version
}

func TestService_Promote_Success(t *testing.T) {
	fixture := newCommitFixture(t, 2, 10)
	content := uniqueContent(t, "magnetar promotion service test content")
	upload := fixture.newUpload(t, "success", content)

	if err := fixture.service.Commit(context.Background(), upload); err != nil {
		t.Fatalf("promote: %v", err)
	}

	version := fixture.committedVersion(t, upload)
	key, err := s3.ObjectKey(upload.ExpectedSHA256)
	if err != nil {
		t.Fatal(err)
	}
	versionSessionID := *version.SessionID
	if versionSessionID != upload.ID || !bytes.Equal(version.ContentSHA256, upload.ExpectedSHA256) {
		t.Fatalf("committed version = %+v, want session %q", version, upload.ID)
	}
	object, err := fixture.db.Repositories().ContentObjects.GetBySHA256(context.Background(), upload.ExpectedSHA256)
	if err != nil {
		t.Fatalf("load content object record: %v", err)
	}
	if object.ObjectKey != key {
		t.Fatalf("content object key = %q, want %q", object.ObjectKey, key)
	}

	reader, err := fixture.objectStore.Store.Get(context.Background(), key)
	if err != nil {
		t.Fatalf("read stored object: %v", err)
	}
	stored, readErr := io.ReadAll(reader)
	closeErr := reader.Close()
	if err := errors.Join(readErr, closeErr); err != nil {
		t.Fatalf("read stored object: %v", err)
	}
	if !bytes.Equal(stored, content) {
		t.Fatal("stored object content does not match staging content")
	}

	putCalls, _ := fixture.objectCounts()
	if putCalls != 1 {
		t.Fatalf("expected one object upload, got %d", putCalls)
	}
}

func TestService_Promote_ExistingObject(t *testing.T) {
	fixture := newCommitFixture(t, 2, 10)
	content := uniqueContent(t, "already stored object")
	upload := fixture.newUpload(t, "existing", content)
	key, err := s3.ObjectKey(upload.ExpectedSHA256)
	if err != nil {
		t.Fatal(err)
	}
	fixture.objectStore.SeedObject(t, key, content)

	if err := fixture.service.Commit(context.Background(), upload); err != nil {
		t.Fatalf("promote existing object: %v", err)
	}
	if fixture.commitCount() != 1 {
		t.Fatalf("commit calls = %d, want 1", fixture.commitCount())
	}
	putCalls, _ := fixture.objectCounts()
	if putCalls != 0 {
		t.Fatalf("expected no upload for existing object, got %d", putCalls)
	}
	_ = fixture.committedVersion(t, upload)
}

func TestService_Promote_SameContentAcrossSourcesCreatesEachVersion(t *testing.T) {
	fixture := newCommitFixture(t, 2, 10)
	content := uniqueContent(t, "shared content across sources")
	uploadA := fixture.newUpload(t, "source-a", content)
	sourceB := fixture.db.SeedSource(t, fixture.agentID, 1<<30)
	uploadB := fixture.newUploadForSource(t, sourceB.ID, "source-b", content)

	if err := fixture.service.Commit(context.Background(), uploadA); err != nil {
		t.Fatalf("promote source A: %v", err)
	}
	if err := fixture.service.Commit(context.Background(), uploadB); err != nil {
		t.Fatalf("promote source B: %v", err)
	}

	if fixture.commitCount() != 2 {
		t.Fatalf("commit calls=%d, want one logical commit per source", fixture.commitCount())
	}
	putCalls, _ := fixture.objectCounts()
	if putCalls != 1 {
		t.Fatalf("object uploads=%d, want a single deduplicated object", putCalls)
	}
	if versionA := fixture.committedVersion(t, uploadA); versionA.SourceID != uploadA.SourceID {
		t.Fatalf("source A version references source %s, want %s", versionA.SourceID, uploadA.SourceID)
	}
	if versionB := fixture.committedVersion(t, uploadB); versionB.SourceID != uploadB.SourceID {
		t.Fatalf("source B version references source %s, want %s", versionB.SourceID, uploadB.SourceID)
	}
}

func TestService_Promote_ExistingCorruptObject(t *testing.T) {
	fixture := newCommitFixture(t, 2, 10)
	upload := fixture.newUpload(t, "corrupt", uniqueContent(t, "expected content"))
	key, err := s3.ObjectKey(upload.ExpectedSHA256)
	if err != nil {
		t.Fatal(err)
	}
	fixture.objectStore.CorruptObject(t, key, []byte("incorrect object content"))

	err = fixture.service.Commit(context.Background(), upload)
	if err == nil {
		t.Fatal("expected corrupt object verification error")
	}
	fixture.assertNoCommittedVersion(t, upload)
	putCalls, _ := fixture.objectCounts()
	if putCalls != 0 {
		t.Fatalf("corrupt object must not be overwritten; got %d uploads", putCalls)
	}
}

func TestService_Promote_ExistingObjectWithWrongSize(t *testing.T) {
	fixture := newCommitFixture(t, 2, 10)
	upload := fixture.newUpload(t, "wrong-object-size", uniqueContent(t, "expected object content"))
	key, err := s3.ObjectKey(upload.ExpectedSHA256)
	if err != nil {
		t.Fatal(err)
	}
	fixture.objectStore.CorruptObject(t, key, []byte("wrong size"))

	err = fixture.service.Commit(context.Background(), upload)
	if err == nil {
		t.Fatal("expected wrong object size verification error")
	}
	fixture.assertNoCommittedVersion(t, upload)
	putCalls, _ := fixture.objectCounts()
	if putCalls != 0 {
		t.Fatalf("incorrect existing object must not be overwritten; got %d uploads", putCalls)
	}
}

func TestService_Promote_HeadFailureDoesNotUploadOrCommit(t *testing.T) {
	fixture := newCommitFixture(t, 2, 10)
	upload := fixture.newUpload(t, "head-failure", uniqueContent(t, "HEAD failure payload"))
	headErr := errors.New("transient object-store HEAD failure")
	fixture.objects.VerifyFn = func(context.Context, string, []byte, int64) (bool, error) {
		return false, headErr
	}

	if err := fixture.service.Commit(context.Background(), upload); !errors.Is(err, headErr) {
		t.Fatalf("error=%v, want HEAD failure", err)
	}
	fixture.assertNoCommittedVersion(t, upload)
	putCalls, _ := fixture.objectCounts()
	if putCalls != 0 {
		t.Fatalf("HEAD failure caused %d object uploads, want 0", putCalls)
	}
	if fixture.commitCount() != 0 {
		t.Fatalf("commit calls=%d, want 0", fixture.commitCount())
	}
	if got := fixture.sessionState(t, upload); got != UploadStateStaged {
		t.Fatalf("state=%s, want STAGED", got)
	}
}

func TestService_Promote_UploadFailure(t *testing.T) {
	fixture := newCommitFixture(t, 2, 10)
	upload := fixture.newUpload(t, "put-failure", uniqueContent(t, "put failure payload"))
	fixture.objects.PutFn = func(context.Context, string, io.Reader, int64, []byte) (s3.ObjectInfo, error) {
		fixture.mu.Lock()
		fixture.putCalls++
		fixture.mu.Unlock()
		return s3.ObjectInfo{}, errors.New("simulated S3 failure")
	}

	err := fixture.service.Commit(context.Background(), upload)
	if err == nil {
		t.Fatal("expected upload failure")
	}
	fixture.assertNoCommittedVersion(t, upload)
	if got := fixture.sessionState(t, upload); got != UploadStateStaged {
		t.Fatalf("state=%s, want STAGED after upload failure", got)
	}
}

func TestService_Promote_DatabaseFailureThenRetry(t *testing.T) {
	fixture := newCommitFixture(t, 2, 10)
	content := uniqueContent(t, "database failure retry payload")
	upload := fixture.newUpload(t, "db-retry", content)
	fixture.setCommitError(errors.New("simulated database failure"))

	err := fixture.service.Commit(context.Background(), upload)
	if err == nil {
		t.Fatal("expected database failure")
	}
	fixture.assertNoCommittedVersion(t, upload)
	if got := fixture.sessionState(t, upload); got != UploadStateStaged {
		t.Fatalf("state=%s, want STAGED after database failure", got)
	}

	key, err := s3.ObjectKey(upload.ExpectedSHA256)
	if err != nil {
		t.Fatal(err)
	}
	exists, err := fixture.objectStore.Store.Verify(context.Background(), key, upload.ExpectedSHA256, upload.ExpectedSize)
	if err != nil || !exists {
		t.Fatalf("expected uploaded object to remain after database failure, Verify = (%t, %v)", exists, err)
	}

	fixture.setCommitError(nil)
	if err := fixture.service.Commit(context.Background(), upload); err != nil {
		t.Fatalf("retry promotion: %v", err)
	}

	putCalls, _ := fixture.objectCounts()
	if putCalls != 1 {
		t.Fatalf("expected one upload across retry, got %d", putCalls)
	}
	if fixture.commitCount() != 2 {
		t.Fatalf("commit attempts = %d, want 2", fixture.commitCount())
	}
	_ = fixture.committedVersion(t, upload)
}

func TestService_Promote_CallerCancellationDoesNotCancelJob(t *testing.T) {
	fixture := newCommitFixture(t, 2, 10)
	upload := fixture.newUpload(t, "cancel", uniqueContent(t, "cancellation payload"))
	fixture.blockVerification()

	ctx, cancel := context.WithCancel(context.Background())
	result := make(chan error, 1)
	go func() {
		result <- fixture.service.Commit(ctx, upload)
	}()

	select {
	case <-fixture.verifyEntered:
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

	fixture.unblockVerification()
	deadline := time.After(3 * time.Second)
	for {
		_, err := fixture.db.Repositories().Versions.GetLatest(context.Background(), upload.SourceID, upload.RelativePath)
		if err == nil {
			break
		}
		if !errors.Is(err, repository.ErrNotFound) {
			t.Fatalf("load committed version: %v", err)
		}
		select {
		case <-deadline:
			t.Fatal("accepted job did not finish after caller cancellation")
		case <-time.After(10 * time.Millisecond):
		}
	}
}

func TestService_Promote_DuplicateRequestsCoalesce(t *testing.T) {
	fixture := newCommitFixture(t, 2, 10)
	upload := fixture.newUpload(t, "duplicate", uniqueContent(t, "coalesced request payload"))
	fixture.blockVerification()

	const callers = 5
	results := make(chan error, callers)
	for i := 0; i < callers; i++ {
		go func() {
			results <- fixture.service.Commit(context.Background(), upload)
		}()
	}

	select {
	case <-fixture.verifyEntered:
	case <-time.After(3 * time.Second):
		t.Fatal("worker did not start verification")
	}
	time.Sleep(50 * time.Millisecond)
	fixture.unblockVerification()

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

	putCalls, _ := fixture.objectCounts()
	if putCalls != 1 {
		t.Fatalf("expected one upload, got %d", putCalls)
	}
	if fixture.commitCount() != 1 {
		t.Fatalf("commit calls = %d, want 1", fixture.commitCount())
	}
	_ = fixture.committedVersion(t, upload)
}

func TestService_Promote_QueueFull(t *testing.T) {
	fixture := newCommitFixture(t, 1, 1)
	uploadA := fixture.newUpload(t, "queue-a", uniqueContent(t, "session A"))
	uploadB := fixture.newUpload(t, "queue-b", uniqueContent(t, "session B"))
	uploadC := fixture.newUpload(t, "queue-c", uniqueContent(t, "session C"))
	fixture.blockVerification()

	resultA := make(chan error, 1)
	go func() {
		resultA <- fixture.service.Commit(context.Background(), uploadA)
	}()
	select {
	case <-fixture.verifyEntered:
	case <-time.After(3 * time.Second):
		t.Fatal("session A did not reach object verification")
	}

	resultB := make(chan error, 1)
	go func() {
		resultB <- fixture.service.Commit(context.Background(), uploadB)
	}()

	deadline := time.After(3 * time.Second)
	for {
		fixture.service.mu.Lock()
		queued := fixture.service.inFlight[uploadB.ID] != nil
		fixture.service.mu.Unlock()
		if queued {
			break
		}
		select {
		case <-deadline:
			t.Fatal("session B was not admitted")
		case <-time.After(time.Millisecond):
		}
	}

	err := fixture.service.Commit(context.Background(), uploadC)
	if !errors.Is(err, ErrPromotionQueueFull) {
		t.Fatalf("expected ErrPromotionQueueFull, got %v", err)
	}

	fixture.unblockVerification()
	for name, result := range map[string]<-chan error{"A": resultA, "B": resultB} {
		select {
		case err := <-result:
			if err != nil {
				t.Errorf("session %s failed: %v", name, err)
			}
		case <-time.After(3 * time.Second):
			t.Errorf("session %s did not finish", name)
		}
	}

	_ = fixture.committedVersion(t, uploadA)
	_ = fixture.committedVersion(t, uploadB)
	fixture.assertNoCommittedVersion(t, uploadC)
	if fixture.commitCount() != 2 {
		t.Fatalf("commit calls = %d, want 2", fixture.commitCount())
	}
}
