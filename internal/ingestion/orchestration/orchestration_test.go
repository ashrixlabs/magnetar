package orchestration

import (
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/ashrixlabs/magnetar/internal/ingestion"
	"github.com/ashrixlabs/magnetar/internal/ingestion/uploadcommit"
	"github.com/ashrixlabs/magnetar/internal/storage/s3"
	"github.com/ashrixlabs/magnetar/internal/testutil"
	"github.com/google/uuid"
)

func createCommittedUpload(t *testing.T, db testutil.TestDB, agentID, sourceID string) ingestion.UploadSession {
	t.Helper()

	now := time.Now().UTC()
	content := []byte("committed upload:" + uuid.NewString())
	hash := sha256.Sum256(content)
	created, err := db.Repositories().UploadSessions.InitUpload(
		context.Background(),
		ingestion.InitUploadRequest{
			AgentID:               agentID,
			SourceID:              sourceID,
			RelativePath:          "orchestration/committed.bin",
			ObservationGeneration: 1,
			ExpectedSize:          int64(len(content)),
			ExpectedSHA256:        hash[:],
		},
		now,
		time.Hour,
	)
	if err != nil {
		t.Fatalf("initialize committed upload: %v", err)
	}
	if created.Disposition != ingestion.InitUploadNewSession || created.Session == nil {
		t.Fatalf("initialize committed upload returned %+v, want a new session", created)
	}
	session := created.Session
	if err := db.Repositories().UploadSessions.AdvanceOffset(
		context.Background(),
		ingestion.AdvanceUploadOffsetParams{
			AgentID:        agentID,
			SessionID:      session.ID,
			ExpectedOffset: 0,
			NewOffset:      int64(len(content)),
		},
		now,
	); err != nil {
		t.Fatalf("advance committed upload offset: %v", err)
	}
	if err := db.Repositories().UploadSessions.MarkStaged(
		context.Background(),
		ingestion.MarkUploadStagedParams{
			AgentID:        agentID,
			SessionID:      session.ID,
			ExpectedSHA256: hash[:],
		},
		now,
	); err != nil {
		t.Fatalf("mark upload staged: %v", err)
	}
	objectKey, err := s3.ObjectKey(hash[:])
	if err != nil {
		t.Fatalf("build object key: %v", err)
	}
	if err := db.Repositories().Versions.Commit(
		context.Background(),
		ingestion.CommitVersionParams{
			SessionID:             session.ID,
			AgentID:               agentID,
			SourceID:              sourceID,
			RelativePath:          session.RelativePath,
			ObservationGeneration: session.ObservationGeneration,
			SizeBytes:             int64(len(content)),
			ContentSHA256:         hash[:],
			ObjectKey:             objectKey,
			Now:                   now,
		},
	); err != nil {
		t.Fatalf("commit upload: %v", err)
	}

	committed, err := db.Repositories().UploadSessions.GetForUpload(
		context.Background(),
		ingestion.GetUploadSessionParams{AgentID: agentID, SessionID: session.ID},
	)
	if err != nil {
		t.Fatalf("load committed upload: %v", err)
	}
	return committed
}

func TestFinalizeUploadCommittedSessionIsIdempotent(t *testing.T) {
	db := testutil.NewTestDB(t)
	agent := db.SeedAgent(t, "orchestration-committed-agent")
	source := db.SeedSource(t, agent.ID, 1<<30)
	session := createCommittedUpload(t, db, agent.ID, source.ID)

	service := &IngestionOrchestrationService{
		uploadRepo: db.Repositories().UploadSessions,
	}

	err := service.FinalizeUpload(context.Background(), ingestion.FinalizeUploadParams{
		AgentID:   agent.ID,
		SessionID: session.ID,
	})
	if err != nil {
		t.Fatalf("retrying finalization of committed session: %v", err)
	}
}

func TestFinalizeUploadPromotesStagedSession(t *testing.T) {
	objectStore := testutil.NewObjectStore(t)
	db := testutil.NewTestDB(t)
	agent := db.SeedAgent(t, "orchestration-staged-agent")
	source := db.SeedSource(t, agent.ID, 1<<30)
	stagingFixture := testutil.NewStaging(t)
	content := []byte("staged upload:" + uuid.NewString())
	hash := sha256.Sum256(content)
	now := time.Now().UTC()
	created, err := db.Repositories().UploadSessions.InitUpload(
		context.Background(),
		ingestion.InitUploadRequest{
			AgentID:               agent.ID,
			SourceID:              source.ID,
			RelativePath:          "orchestration/staged.bin",
			ObservationGeneration: 1,
			ExpectedSize:          int64(len(content)),
			ExpectedSHA256:        hash[:],
		},
		now,
		time.Hour,
	)
	if err != nil {
		t.Fatalf("initialize staged upload: %v", err)
	}
	if created.Disposition != ingestion.InitUploadNewSession || created.Session == nil {
		t.Fatalf("initialize staged upload returned %+v, want a new session", created)
	}
	session := created.Session

	file, err := stagingFixture.FS.Create(session.ID)
	if err != nil {
		t.Fatalf("create staged file: %v", err)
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
		t.Fatalf("write staged file: %v", err)
	}
	if err := db.Repositories().UploadSessions.AdvanceOffset(
		context.Background(),
		ingestion.AdvanceUploadOffsetParams{
			AgentID:        agent.ID,
			SessionID:      session.ID,
			ExpectedOffset: 0,
			NewOffset:      int64(len(content)),
		},
		now,
	); err != nil {
		t.Fatalf("advance staged upload offset: %v", err)
	}
	if err := db.Repositories().UploadSessions.MarkStaged(
		context.Background(),
		ingestion.MarkUploadStagedParams{
			AgentID:        agent.ID,
			SessionID:      session.ID,
			ExpectedSHA256: hash[:],
		},
		now,
	); err != nil {
		t.Fatalf("mark upload staged: %v", err)
	}

	objects := objectStore.Decorator()
	objectKey := ""
	objects.PutFn = func(ctx context.Context, key string, body io.Reader, size int64, digest []byte) (s3.ObjectInfo, error) {
		objectKey = key
		return objectStore.Store.Put(ctx, key, body, size, digest)
	}
	t.Cleanup(func() {
		if objectKey == "" {
			return
		}
		if err := objectStore.Store.Delete(context.Background(), objectKey); err != nil {
			t.Errorf("delete promoted test object %q: %v", objectKey, err)
		}
	})

	committer, err := uploadcommit.NewUploadCommitService(
		context.Background(),
		db.Repositories().Versions,
		db.Repositories().UploadSessions,
		stagingFixture.FS,
		objects,
		1,
		1,
		uploadcommit.SchedulerConfig{
			BatchSize:     1,
			ScanInterval:  time.Hour,
			RetryInterval: time.Millisecond,
		},
	)
	if err != nil {
		t.Fatalf("create upload committer: %v", err)
	}
	t.Cleanup(committer.Close)

	service := &IngestionOrchestrationService{
		uploadRepo: db.Repositories().UploadSessions,
		committer:  committer,
	}
	if err := service.FinalizeUpload(context.Background(), ingestion.FinalizeUploadParams{
		AgentID:   agent.ID,
		SessionID: session.ID,
	}); err != nil {
		t.Fatalf("finalize staged upload: %v", err)
	}

	finalized, err := db.Repositories().UploadSessions.GetForUpload(
		context.Background(),
		ingestion.GetUploadSessionParams{AgentID: agent.ID, SessionID: session.ID},
	)
	if err != nil {
		t.Fatalf("load finalized upload: %v", err)
	}
	if finalized.State != ingestion.UploadStateCommitted {
		t.Fatalf("finalized upload state = %s, want COMMITTED", finalized.State)
	}
	if objectKey == "" {
		t.Fatal("expected content object to be uploaded")
	}
}
