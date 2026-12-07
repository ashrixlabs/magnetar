package orchestration

import (
	"context"
	"crypto/sha256"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/ashrixlabs/magnetar/internal/ingestion"
	"github.com/ashrixlabs/magnetar/internal/ingestion/uploadcommit"
	"github.com/ashrixlabs/magnetar/internal/storage/s3"
	"github.com/ashrixlabs/magnetar/internal/storage/staging"
)

type committedUploadRepo struct {
	ingestion.UploadRepository
}

func (committedUploadRepo) GetForUpload(
	context.Context,
	ingestion.GetUploadSessionParams,
) (ingestion.UploadSession, error) {
	return ingestion.UploadSession{State: ingestion.UploadStateCommitted}, nil
}

type stagedUploadRepo struct {
	ingestion.UploadRepository
	ingestion.IngestedVersionRepository

	session     ingestion.UploadSession
	commitCalls int
	mu          sync.Mutex
}

// RecordPromotionFailure implements [upload_commit.stagedUploadRepository].
func (r *stagedUploadRepo) RecordPromotionFailure(ctx context.Context, params ingestion.RecordPromotionFailureParams, now time.Time) error {
	panic("unimplemented")
}

func (r *stagedUploadRepo) GetForUpload(
	context.Context,
	ingestion.GetUploadSessionParams,
) (ingestion.UploadSession, error) {
	return r.session, nil
}

func (*stagedUploadRepo) ListStaged(context.Context, time.Time, int) ([]ingestion.UploadSession, error) {
	return nil, nil
}

func (r *stagedUploadRepo) Commit(context.Context, ingestion.CommitVersionParams) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.commitCalls++
	return nil
}

func (*stagedUploadRepo) GetLatest(context.Context, string, string) (ingestion.IngestedVersion, error) {
	return ingestion.IngestedVersion{}, nil
}

func (*stagedUploadRepo) ListByPath(context.Context, string, string, int) ([]ingestion.IngestedVersion, error) {
	return nil, nil
}

type testObjectStore struct{}

func (testObjectStore) Verify(context.Context, string, []byte, int64) (bool, error) {
	return false, nil
}

func (testObjectStore) Put(
	_ context.Context,
	key string,
	reader io.Reader,
	size int64,
	hash []byte,
) (s3.ObjectInfo, error) {
	if _, err := io.Copy(io.Discard, reader); err != nil {
		return s3.ObjectInfo{}, err
	}
	return s3.ObjectInfo{Key: key, Size: size}, nil
}

func TestFinalizeUploadCommittedSessionIsIdempotent(t *testing.T) {
	service := &IngestionOrchestrationService{
		uploadRepo: committedUploadRepo{},
	}

	err := service.FinalizeUpload(context.Background(), ingestion.FinalizeUploadParams{
		AgentID:   "agent-1",
		SessionID: "session-1",
	})
	if err != nil {
		t.Fatalf("retrying finalization of committed session: %v", err)
	}
}

func TestFinalizeUploadPromotesStagedSession(t *testing.T) {
	content := []byte("staged upload")
	hash := sha256.Sum256(content)
	repo := &stagedUploadRepo{
		session: ingestion.UploadSession{
			ID:             "11111111-1111-4111-8111-111111111111",
			AgentID:        "agent-1",
			SourceID:       "source-1",
			RelativePath:   "file.txt",
			ExpectedSize:   int64(len(content)),
			ExpectedSHA256: hash[:],
			State:          ingestion.UploadStateStaged,
		},
	}
	stagingStorage, err := staging.NewFilesystem(t.TempDir())
	if err != nil {
		t.Fatalf("create staging storage: %v", err)
	}
	t.Cleanup(func() {
		if err := stagingStorage.Close(); err != nil {
			t.Errorf("close staging storage: %v", err)
		}
	})
	file, err := stagingStorage.Create(repo.session.ID)
	if err != nil {
		t.Fatalf("create staged file: %v", err)
	}
	if _, err := file.WriteAt(content, 0); err != nil {
		t.Fatalf("write staged file: %v", err)
	}
	if err := file.Sync(); err != nil {
		t.Fatalf("sync staged file: %v", err)
	}
	if err := file.Close(); err != nil {
		t.Fatalf("close staged file: %v", err)
	}

	committer, err := uploadcommit.NewUploadCommitService(
		context.Background(),
		repo,
		repo,
		stagingStorage,
		testObjectStore{},
		1,
		1,
		uploadcommit.SchedulerConfig{
			BatchSize:     1,
			ScanInterval:  1,
			RetryInterval: 1,
		},
	)
	if err != nil {
		t.Fatalf("create upload committer: %v", err)
	}
	t.Cleanup(committer.Close)

	service := &IngestionOrchestrationService{
		uploadRepo: repo,
		committer:  committer,
	}
	if err := service.FinalizeUpload(context.Background(), ingestion.FinalizeUploadParams{
		AgentID:   repo.session.AgentID,
		SessionID: repo.session.ID,
	}); err != nil {
		t.Fatalf("finalize staged upload: %v", err)
	}

	repo.mu.Lock()
	defer repo.mu.Unlock()
	if repo.commitCalls != 1 {
		t.Fatalf("expected one version commit, got %d", repo.commitCalls)
	}
}
