package grpc

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/ashrixlabs/magnetar/internal/agent"
	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/ashrixlabs/magnetar/internal/ingestion"
	proto "github.com/ashrixlabs/magnetar/proto/gen"
)

type uploadOpenerStub struct {
	called      bool
	agent       string
	req         ingestion.InitUploadRequest
	result      ingestion.InitUploadResult
	reqChunk    ingestion.UploadChunkParams
	reqFinalize ingestion.FinalizeUploadParams
	resultChunk ingestion.UploadChunkResult
	err         error
}

func (s *uploadOpenerStub) OpenOrResumeUpload(
	_ context.Context,
	req ingestion.InitUploadRequest,
) (ingestion.InitUploadResult, error) {
	s.called = true
	s.agent = req.AgentID
	s.req = req
	return s.result, s.err
}

func (s *uploadOpenerStub) UploadChunk(
	_ context.Context,
	req ingestion.UploadChunkParams,
) (ingestion.UploadChunkResult, error) {
	s.called = true
	s.agent = req.AgentID
	s.reqChunk = req
	return s.resultChunk, s.err
}

func (s *uploadOpenerStub) FinalizeUpload(
	_ context.Context,
	params ingestion.FinalizeUploadParams,
) error {
	s.called = true
	s.reqFinalize = params
	return s.err
}

func TestOpenOrResumeUpload_RequiresAuthentication(t *testing.T) {
	stub := &uploadOpenerStub{}
	handler := NewIngestionHandler(stub, nil)

	_, err := handler.OpenOrResumeUpload(
		context.Background(),
		&proto.OpenOrResumeUploadRequest{},
	)

	if status.Code(err) != codes.Unauthenticated {
		t.Fatalf("status = %v, want Unauthenticated", status.Code(err))
	}
	if stub.called {
		t.Fatal("service must not be called without authentication")
	}
}

func TestOpenOrResumeUpload_RejectsNilRequest(t *testing.T) {
	handler := NewIngestionHandler(&uploadOpenerStub{}, nil)

	_, err := handler.OpenOrResumeUpload(context.Background(), nil)

	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("status = %v, want InvalidArgument", status.Code(err))
	}
}

func TestFinalizeUpload_DelegatesAuthenticatedSession(t *testing.T) {
	stub := &uploadOpenerStub{}
	handler := NewIngestionHandler(stub, nil)
	ctx := agent.ContextWithPrincipal(
		context.Background(),
		agent.Principal{AgentID: "agent-1"},
	)

	response, err := handler.FinalizeUpload(ctx, &proto.FinalizeUploadRequest{
		UploadSessionId: "session-1",
	})
	if err != nil {
		t.Fatalf("FinalizeUpload() error = %v", err)
	}
	if response == nil {
		t.Fatal("FinalizeUpload() returned a nil response")
	}
	if !stub.called || stub.reqFinalize != (ingestion.FinalizeUploadParams{
		AgentID:   "agent-1",
		SessionID: "session-1",
	}) {
		t.Fatalf("finalize params = %+v, want authenticated agent and session", stub.reqFinalize)
	}
}

func TestFinalizeUpload_RejectsNilRequest(t *testing.T) {
	handler := NewIngestionHandler(&uploadOpenerStub{}, nil)

	_, err := handler.FinalizeUpload(context.Background(), nil)
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("status = %v, want InvalidArgument", status.Code(err))
	}
}

func TestMapUploadError(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want codes.Code
	}{
		{"invalid request", ingestion.ErrInvalidUploadRequest, codes.InvalidArgument},
		{"source not found", ingestion.ErrSourceNotFound, codes.NotFound},
		{"source disabled", ingestion.ErrSourceDisabled, codes.FailedPrecondition},
		{"file too large", ingestion.ErrSourceFileTooLarge, codes.ResourceExhausted},
		{"stale generation", ingestion.ErrStaleUploadObservation, codes.FailedPrecondition},
		{"generation conflict", ingestion.ErrUploadObservationConflict, codes.Aborted},
		{"expired session", ingestion.ErrUploadSessionExpired, codes.FailedPrecondition},
		{"missing upload session", ingestion.ErrUploadSessionNotFound, codes.NotFound},
		{"inactive upload session", ingestion.ErrUploadSessionNotActive, codes.FailedPrecondition},
		{"incomplete upload", ingestion.ErrUploadIncomplete, codes.FailedPrecondition},
		{"integrity mismatch", ingestion.ErrUploadIntegrityMismatch, codes.DataLoss},
		{"staging recovery required", ingestion.ErrStagingRecoveryRequired, codes.FailedPrecondition},
		{"finalization queue full", ingestion.ErrFinalizationBackpressure, codes.ResourceExhausted},
		{"non-finalizable session", ingestion.ErrSessionNotFinalizable, codes.FailedPrecondition},
		{"promotion conflict", ingestion.ErrPromotionConflict, codes.Aborted},
		{"promotion queue full", ingestion.ErrPromotionQueueFull, codes.ResourceExhausted},
		{"object size conflict", ingestion.ErrContentObjectSizeConflict, codes.DataLoss},
		{"unexpected error", errors.New("database unavailable"), codes.Internal},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := mapUploadError(tt.err)
			if status.Code(got) != tt.want {
				t.Fatalf("status = %v, want %v", status.Code(got), tt.want)
			}
		})
	}
}

func TestUploadResultToProto_NewSession(t *testing.T) {
	sessionID := uuid.New().String()
	expiresAt := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)

	result := ingestion.InitUploadResult{
		Disposition: ingestion.InitUploadNewSession,
		Session: &ingestion.UploadSession{
			ID:            sessionID,
			DurableOffset: 4096,
			State:         ingestion.UploadStateUploading,
			ExpiresAt:     expiresAt,
		},
	}

	got := uploadResultToProto(result)

	if got.GetSessionId() != sessionID {
		t.Fatalf("session ID = %q, want %q", got.GetSessionId(), sessionID)
	}
	if got.GetDurableOffset() != 4096 {
		t.Fatalf("durable offset = %d, want 4096", got.GetDurableOffset())
	}
	if got.GetState() != "UPLOADING" {
		t.Fatalf("state = %q, want UPLOADING", got.GetState())
	}
	if got.GetExpiresAt() == nil || !got.GetExpiresAt().AsTime().Equal(expiresAt) {
		t.Fatalf("unexpected expiry timestamp: %v", got.GetExpiresAt())
	}
	if got.GetDisposition() != proto.OpenOrResumeUploadResponse_NEW_SESSION {
		t.Fatalf("unexpected disposition: %v", got.GetDisposition())
	}
}

func TestUploadResultToProto_CommittedDeduplicated(t *testing.T) {
	versionID := uuid.New().String()

	got := uploadResultToProto(ingestion.InitUploadResult{
		Disposition: ingestion.InitUploadCommittedDeduplicated,
		VersionID:   &versionID,
	})

	if got.GetVersionId() != versionID {
		t.Fatalf("version ID = %q, want %q", got.GetVersionId(), versionID)
	}
	if got.GetSessionId() != "" {
		t.Fatalf("committed result must not contain session ID: %q", got.GetSessionId())
	}
}
