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

type UploadOpener interface {
	OpenOrResumeUpload(ctx context.Context, req ingestion.InitUploadRequest) (ingestion.InitUploadResult, error)
	UploadChunk(ctx context.Context, params ingestion.UploadChunkParams) (ingestion.UploadChunkResult, error)
}

type IngestionHandler struct {
	pb.UnimplementedIngestionServiceServer
	uploads UploadOpener
}

func NewIngestionHandler(uploads UploadOpener) *IngestionHandler {
	return &IngestionHandler{uploads: uploads}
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

	result, err := h.uploads.OpenOrResumeUpload(ctx, domainReq)
	if err != nil {
		return nil, mapUploadError(err)
	}

	return uploadResultToProto(result), status.Error(codes.Unimplemented, "not implemented")
}

func (h *IngestionHandler) UploadChunk(ctx context.Context, req *pb.UploadChunkRequest) (*pb.UploadChunkResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request is required")
	}

	principal, err := agent.PrincipalFromContext(ctx)
	if err != nil {
		return nil, status.Error(codes.Unauthenticated, "unauthenticated")
	}

	result, err := h.uploads.UploadChunk(
		ctx,
		ingestion.UploadChunkParams{
			AgentID:   principal.AgentID,
			SessionID: req.UploadSessionId,
			Offset:    int64(req.Offset),
			Data:      req.GetData(),
		},
	)
	if err != nil {
		return nil, mapUploadError(err)
	}

	return &proto.UploadChunkResponse{
		DurableOffset: uint64(result.DurableOffset),
		Duplicate:     result.Duplicate,
	}, nil
}

func (h *IngestionHandler) FinalizeUpload(ctx context.Context, req *pb.FinalizeUploadRequest) (*pb.FinalizeUploadResponse, error) {
	principal, err := agent.PrincipalFromContext(ctx)
	if err != nil {
		return nil, status.Error(codes.Unauthenticated, "unauthenticated")
	}

	// The authenticated identity is authoritative.
	_ = principal.AgentID
	return nil, status.Error(codes.Unimplemented, "not implemented")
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
