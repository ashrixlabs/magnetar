package uploadstart

import (
	"context"
	"errors"
	"testing"
	"time"

	. "github.com/ashrixlabs/magnetar/internal/ingestion"
	"github.com/ashrixlabs/magnetar/internal/ingestion/validation"
	"github.com/ashrixlabs/magnetar/internal/testutil"
)

func validInitUploadRequest(agentID, sourceID string) InitUploadRequest {
	return InitUploadRequest{
		AgentID:               agentID,
		SourceID:              sourceID,
		RelativePath:          "documents/report.pdf",
		ObservationGeneration: 1,
		ExpectedSize:          1024,
		ExpectedSHA256:        make([]byte, validation.SHA256Size),
	}
}

type uploadStartFixture struct {
	service   *UploadStartService
	db        testutil.TestDB
	decorated *testutil.DecoratedRepositories
	request   InitUploadRequest
	calls     int
	lastReq   InitUploadRequest
	lastNow   time.Time
	lastTTL   time.Duration
}

func newUploadStartFixture(t *testing.T, ttl time.Duration) *uploadStartFixture {
	t.Helper()

	db := testutil.NewTestDB(t)
	createdAgent := db.SeedAgent(t, "upload-start-agent")
	source := db.SeedSource(t, createdAgent.ID, 1<<30)
	fixture := &uploadStartFixture{
		db:        db,
		decorated: db.Decorated(),
		request:   validInitUploadRequest(createdAgent.ID, source.ID),
	}
	fixture.decorated.UploadSessions.InitUploadFn = func(
		ctx context.Context,
		req InitUploadRequest,
		now time.Time,
		sessionTTL time.Duration,
	) (InitUploadResult, error) {
		fixture.calls++
		fixture.lastReq = req
		fixture.lastNow = now
		fixture.lastTTL = sessionTTL
		return db.Repositories().UploadSessions.InitUpload(ctx, req, now, sessionTTL)
	}

	service, err := NewUploadStartService(fixture.decorated.Repositories().UploadSessions, ttl)
	if err != nil {
		t.Fatal(err)
	}
	fixture.service = service
	return fixture
}

func TestUploadService_OpenOrResumeUpload(t *testing.T) {
	now := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)
	ttl := 30 * time.Minute
	fixture := newUploadStartFixture(t, ttl)
	fixture.service.now = func() time.Time { return now }

	got, err := fixture.service.OpenOrResumeUpload(context.Background(), fixture.request)
	if err != nil {
		t.Fatalf("OpenOrResumeUpload() error = %v", err)
	}

	if fixture.calls != 1 {
		t.Fatalf("repository calls = %d, want 1", fixture.calls)
	}
	if fixture.lastReq.AgentID != fixture.request.AgentID || fixture.lastReq.SourceID != fixture.request.SourceID {
		t.Fatalf("repository request = %+v, want agent/source %q/%q", fixture.lastReq, fixture.request.AgentID, fixture.request.SourceID)
	}
	if !fixture.lastNow.Equal(now) {
		t.Fatalf("repository time = %v, want %v", fixture.lastNow, now)
	}
	if fixture.lastTTL != ttl {
		t.Fatalf("repository TTL = %v, want %v", fixture.lastTTL, ttl)
	}
	if got.Disposition != InitUploadNewSession {
		t.Fatalf("disposition = %v, want %v", got.Disposition, InitUploadNewSession)
	}
	if got.Session == nil {
		t.Fatal("expected a created upload session")
	}
	if got.Session.AgentID != fixture.request.AgentID ||
		got.Session.SourceID != fixture.request.SourceID ||
		got.Session.RelativePath != fixture.request.RelativePath ||
		got.Session.ObservationGeneration != fixture.request.ObservationGeneration ||
		got.Session.ExpectedSize != fixture.request.ExpectedSize ||
		got.Session.State != UploadStateUploading ||
		!got.Session.ExpiresAt.Equal(now.Add(ttl)) {
		t.Fatalf("created session does not match request and expiry: %+v", got.Session)
	}

	persisted, err := fixture.db.Repositories().UploadSessions.GetForUpload(context.Background(), GetUploadSessionParams{
		AgentID:   fixture.request.AgentID,
		SessionID: got.Session.ID,
	})
	if err != nil {
		t.Fatalf("load persisted upload session: %v", err)
	}
	if persisted.ID != got.Session.ID ||
		persisted.RelativePath != fixture.request.RelativePath ||
		persisted.ObservationGeneration != fixture.request.ObservationGeneration ||
		persisted.State != UploadStateUploading {
		t.Fatalf("persisted session = %+v, want created upload session", persisted)
	}
}

func TestUploadService_OpenOrResumeUploadTwiceWithSameReq(t *testing.T) {
	fixture := newUploadStartFixture(t, time.Minute)
	_, err := fixture.service.OpenOrResumeUpload(context.Background(), fixture.request)
	resp1, err := fixture.service.OpenOrResumeUpload(context.Background(), fixture.request)

	if err != nil {
		t.Fatalf("open upload err: %v", err)
	}

	if resp1.Disposition != InitUploadResumedSession {
		t.Fatalf("expected disposition: %v; but got %v", InitUploadResumedSession, resp1.Disposition)
	}

	if resp1.Session.DurableOffset != 0 {
		t.Fatalf("expected durable offset to be 0; but got %v", resp1.Session.DurableOffset)
	}
}

func TestUploadService_RejectsInvalidRequestBeforeRepository(t *testing.T) {
	fixture := newUploadStartFixture(t, time.Minute)
	req := fixture.request
	req.ExpectedSize = -1

	_, err := fixture.service.OpenOrResumeUpload(context.Background(), req)
	if !errors.Is(err, ErrInvalidUploadRequest) {
		t.Fatalf("expected ErrInvalidUploadRequest, got %v", err)
	}
	if fixture.calls != 0 {
		t.Fatal("repository must not be called for invalid input")
	}
}

func TestUploadService_RejectsMissingAgent(t *testing.T) {
	fixture := newUploadStartFixture(t, time.Minute)
	req := fixture.request
	req.AgentID = ""

	_, err := fixture.service.OpenOrResumeUpload(context.Background(), req)
	if !errors.Is(err, ErrInvalidUploadRequest) {
		t.Fatalf("expected ErrInvalidUploadRequest, got %v", err)
	}
	if fixture.calls != 0 {
		t.Fatal("repository must not be called without an authenticated agent")
	}
}

func TestUploadService_RejectsInvalidSessionTTL(t *testing.T) {
	fixture := newUploadStartFixture(t, time.Minute)
	_, err := NewUploadStartService(fixture.decorated.Repositories().UploadSessions, 0)

	if err == nil {
		t.Fatal("expected invalid TTL error")
	}
	if err.Error() != "upload session TTL must be positive" {
		t.Fatalf("expected invalid TTL error, got %v", err)
	}
	if fixture.calls != 0 {
		t.Fatal("repository must not be called with invalid TTL")
	}
}

func TestUploadService_PropagatesRepositoryError(t *testing.T) {
	fixture := newUploadStartFixture(t, time.Minute)
	repoErr := errors.New("database unavailable")
	fixture.decorated.UploadSessions.InitUploadFn = func(
		context.Context,
		InitUploadRequest,
		time.Time,
		time.Duration,
	) (InitUploadResult, error) {
		fixture.calls++
		return InitUploadResult{}, repoErr
	}

	_, err := fixture.service.OpenOrResumeUpload(context.Background(), fixture.request)
	if !errors.Is(err, repoErr) {
		t.Fatalf("expected repository error %v, got %v", repoErr, err)
	}
	if fixture.calls != 1 {
		t.Fatalf("repository calls = %d, want 1", fixture.calls)
	}
}
