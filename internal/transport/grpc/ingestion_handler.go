package grpc

import (
	"context"

	"github.com/ashrixlabs/magnetar/internal/agent"
	"github.com/ashrixlabs/magnetar/internal/ingestion"
	pb "github.com/ashrixlabs/magnetar/proto/gen"
	proto "github.com/ashrixlabs/magnetar/proto/gen"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type IngestionUploadService interface {
	OpenOrResumeUpload(ctx context.Context, req ingestion.InitUploadRequest) (ingestion.InitUploadResult, error)
	UploadChunk(ctx context.Context, params ingestion.UploadChunkParams) (ingestion.UploadChunkResult, error)
	FinalizeUpload(ctx context.Context, params ingestion.FinalizeUploadParams) error
}

type IngestionObserver interface {
	RecordRejection(err error)
	ChunkAccepted(bytes int64)
}

type IngestionHandler struct {
	pb.UnimplementedIngestionServiceServer
	IngestionService IngestionUploadService
	observer         IngestionObserver
}

func NewIngestionHandler(ingestionService IngestionUploadService, observer IngestionObserver) *IngestionHandler {
	return &IngestionHandler{IngestionService: ingestionService, observer: observer}
}

func (h *IngestionHandler) OpenOrResumeUpload(ctx context.Context, req *pb.OpenOrResumeUploadRequest) (*pb.OpenOrResumeUploadResponse, error) {

	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request is required")
	}

	principal, err := agent.PrincipalFromContext(ctx)
	if err != nil {
		return nil, status.Error(codes.Unauthenticated, "unauthenticated")
	}

	if principal.AgentID == "" || req.SourceId == "" {
		return nil, status.Error(codes.Unauthenticated, "invalid authenticated principal")
	}

	domainReq := ingestion.InitUploadRequest{
		AgentID:               principal.AgentID,
		SourceID:              req.SourceId,
		RelativePath:          req.GetRelativePath(),
		ObservationGeneration: req.GetObservationGeneration(),
		ExpectedSize:          req.ExpectedSize,
		ExpectedSHA256:        req.ExpectedSha256,
		SourceMtimeNS:         req.GetSourceMtimeNs(),
		SourceCtimeNS:         req.GetSourceCtimeNs(),
	}

	result, err := h.IngestionService.OpenOrResumeUpload(ctx, domainReq)
	if err != nil {
		if h.observer != nil {
			h.observer.RecordRejection(err)
		}
		return nil, mapUploadError(err)
	}

	return uploadResultToProto(result), nil
}

func (h *IngestionHandler) UploadChunk(ctx context.Context, req *pb.UploadChunkRequest) (*pb.UploadChunkResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request is required")
	}

	principal, err := agent.PrincipalFromContext(ctx)
	if err != nil {
		return nil, status.Error(codes.Unauthenticated, "unauthenticated")
	}

	result, err := h.IngestionService.UploadChunk(
		ctx,
		ingestion.UploadChunkParams{
			AgentID:   principal.AgentID,
			SessionID: req.UploadSessionId,
			Offset:    int64(req.Offset),
			Data:      req.GetData(),
		},
	)
	if err != nil {
		if h.observer != nil {
			h.observer.RecordRejection(err)
		}
		return nil, mapUploadError(err)
	}

	if h.observer != nil && !result.Duplicate {
		h.observer.ChunkAccepted(int64(len(req.GetData())))
	}

	return &proto.UploadChunkResponse{
		DurableOffset: uint64(result.DurableOffset),
		Duplicate:     result.Duplicate,
	}, nil
}

func (h *IngestionHandler) FinalizeUpload(ctx context.Context, req *pb.FinalizeUploadRequest) (*pb.FinalizeUploadResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request is required")
	}

	principal, err := agent.PrincipalFromContext(ctx)
	if err != nil {
		return nil, status.Error(codes.Unauthenticated, "unauthenticated")
	}

	err = h.IngestionService.FinalizeUpload(ctx, ingestion.FinalizeUploadParams{
		AgentID:   principal.AgentID,
		SessionID: req.GetUploadSessionId(),
	})
	if err != nil {
		return nil, mapUploadError(err)
	}

	return &pb.FinalizeUploadResponse{}, nil
}

func uploadResultToProto(result ingestion.InitUploadResult) *proto.OpenOrResumeUploadResponse {
	resp := &proto.OpenOrResumeUploadResponse{}

	switch result.Disposition {
	case ingestion.InitUploadNewSession:
		resp.Disposition = proto.OpenOrResumeUploadResponse_NEW_SESSION
	case ingestion.InitUploadResumedSession:
		resp.Disposition = proto.OpenOrResumeUploadResponse_RESUMED_SESSION
	case ingestion.InitUploadAlreadyCommitted:
		resp.Disposition = proto.OpenOrResumeUploadResponse_ALREADY_COMMITTED
	case ingestion.InitUploadCommittedDeduplicated:
		resp.Disposition = proto.OpenOrResumeUploadResponse_COMMITTED_DEDUPLICATED
	}

	if result.Session != nil {
		resp.SessionId = result.Session.ID
		resp.DurableOffset = result.Session.DurableOffset
		resp.State = string(result.Session.State)

		if !result.Session.ExpiresAt.IsZero() {
			resp.ExpiresAt = timestamppb.New(result.Session.ExpiresAt)
		}
	}

	if result.VersionID != nil {
		resp.VersionId = *result.VersionID
	}

	return resp
}
