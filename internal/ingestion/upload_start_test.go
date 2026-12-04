package ingestion

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/ashrixlabs/magnetar/internal/ingestion/backpressure"
	"github.com/ashrixlabs/magnetar/internal/ingestion/validation"
	"github.com/ashrixlabs/magnetar/internal/storage/staging"
	"github.com/google/uuid"
)

var SHA256Size = validation.SHA256Size

func validInitUploadRequest() InitUploadRequest {
	return InitUploadRequest{
		AgentID:               "agent-1",
		SourceID:              "source-id",
		RelativePath:          "documents/report.pdf",
		ObservationGeneration: 1,
		ExpectedSize:          1024,
		ExpectedSHA256:        make([]byte, SHA256Size),
	}
}

type uploadRepoStub struct {
	called bool
	agent  string
	req    InitUploadRequest
	now    time.Time
	ttl    time.Duration
	result InitUploadResult
	err    error
}

func (s *uploadRepoStub) InitUpload(
	_ context.Context,
	req InitUploadRequest,
	now time.Time,
	ttl time.Duration,
) (InitUploadResult, error) {
	s.called = true
	s.agent = req.AgentID
	s.req = req
	s.now = now
	s.ttl = ttl
	return s.result, s.err
}

func (s *uploadRepoStub) GetForUpload(ctx context.Context, params GetUploadSessionParams) (UploadSession, error) {
	return UploadSession{}, nil
}
func (s *uploadRepoStub) AdvanceOffset(ctx context.Context, params AdvanceUploadOffsetParams, now time.Time) error {
	return nil
}
func (s *uploadRepoStub) MarkStaged(ctx context.Context, params MarkUploadStagedParams, now time.Time) error {
	return nil
}
func (s *uploadRepoStub) MarkRejected(ctx context.Context, params MarkUploadStagedParams, now time.Time) error {
	return nil
}


func TestUploadService_OpenOrResumeUpload(t *testing.T) {
	now := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)
	ttl := 30 * time.Minute

	req := validInitUploadRequest()

	expected := InitUploadResult{
		Disposition: InitUploadNewSession,
		Session: &UploadSession{
			ID:        uuid.New().String(),
			AgentID:   req.AgentID,
			State:     UploadStateUploading,
			ExpiresAt: now.Add(ttl),
		},
	}

	repo := &uploadRepoStub{result: expected}
	svc, err := NewIngestionService(
		repo,
		&backpressure.UploadAdmission{},
		ttl,
		&backpressure.StagingQuota{},
		&staging.Filesystem{},
		10000,
	)
	svc.now = func() time.Time { return now }

	got, err := svc.OpenOrResumeUpload(context.Background(), req)
	if err != nil {
		t.Fatalf("OpenOrResumeUpload() error = %v", err)
	}

	if !repo.called {
		t.Fatal("repository was not called")
	}
	if repo.agent != req.AgentID {
		t.Fatalf("agent ID = %s, want %s", repo.agent, req.AgentID)
	}
	if repo.now != now {
		t.Fatalf("repository time = %v, want %v", repo.now, now)
	}
	if repo.ttl != ttl {
		t.Fatalf("repository TTL = %v, want %v", repo.ttl, ttl)
	}
	if got.Disposition != expected.Disposition {
		t.Fatalf("disposition = %v, want %v", got.Disposition, expected.Disposition)
	}
}

func TestUploadService_RejectsInvalidRequestBeforeRepository(t *testing.T) {
	repo := &uploadRepoStub{}
	svc, err := NewIngestionService(
		repo,
		&backpressure.UploadAdmission{},
		time.Minute,
		&backpressure.StagingQuota{},
		&staging.Filesystem{},
		10000,
	)

	req := validInitUploadRequest()
	req.ExpectedSize = -1

	_, err = svc.OpenOrResumeUpload(context.Background(), req)

	if !errors.Is(err, ErrInvalidUploadRequest) {
		t.Fatalf("expected ErrInvalidUploadRequest, got %v", err)
	}
	if repo.called {
		t.Fatal("repository must not be called for invalid input")
	}
}

func TestUploadService_RejectsMissingAgent(t *testing.T) {
	repo := &uploadRepoStub{}
	svc, err := NewIngestionService(
		repo,
		&backpressure.UploadAdmission{},
		time.Minute,
		&backpressure.StagingQuota{},
		&staging.Filesystem{},
		10000,
	)

	if err != nil {
		t.Fatal(err)
	}

	req := validInitUploadRequest()
	req.AgentID = ""

	_, err = svc.OpenOrResumeUpload(
		context.Background(),
		req,
	)

	if !errors.Is(err, ErrInvalidUploadRequest) {
		t.Fatalf("expected ErrInvalidUploadRequest, got %v", err)
	}
	if repo.called {
		t.Fatal("repository must not be called without an authenticated agent")
	}
}

func TestUploadService_RejectsInvalidSessionTTL(t *testing.T) {
	repo := &uploadRepoStub{}
	_, err := NewIngestionService(
		repo,
		&backpressure.UploadAdmission{},
		0,
		&backpressure.StagingQuota{},
		&staging.Filesystem{},
		10000,
	)

	if err == nil {
		t.Fatal("expected invalid TTL error")
	}
	if err.Error() != "upload session TTL must be positive" {
		t.Fatalf("expected invalid TTL error, got %v", err)
	}
	if repo.called {
		t.Fatal("repository must not be called with invalid TTL")
	}
}

func TestUploadService_PropagatesRepositoryError(t *testing.T) {
	repoErr := errors.New("database unavailable")
	repo := &uploadRepoStub{err: repoErr}
	svc, err := NewIngestionService(
		repo,
		&backpressure.UploadAdmission{},
		time.Minute,
		&backpressure.StagingQuota{},
		&staging.Filesystem{},
		10000,
	)

	if err != nil {
		t.Fatal(err)
	}

	_, err = svc.OpenOrResumeUpload(
		context.Background(),
		validInitUploadRequest(),
	)

	if !errors.Is(err, repoErr) {
		t.Fatalf("expected repository error %v, got %v", repoErr, err)
	}
}
