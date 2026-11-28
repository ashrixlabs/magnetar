package grpc

import (
	"context"

	"github.com/ashrixlabs/magnetar/internal/agent"
	pb "github.com/ashrixlabs/magnetar/proto/gen"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type IngestionHandler struct {
	pb.UnimplementedIngestionServiceServer
}

func NewIngestionHandler() *IngestionHandler {
	return &IngestionHandler{}
}

func (h *IngestionHandler) OpenOrResumeUpload(ctx context.Context, req *pb.OpenOrResumeUploadRequest) (*pb.OpenOrResumeUploadResponse, error) {

	principal, err := agent.PrincipalFromContext(ctx)
	if err != nil {
		return nil, status.Error(codes.Unauthenticated, "unauthenticated")
	}

	// The authenticated identity is authoritative.
	_ = principal.AgentID

	// Resolve the source using both its ID and the authenticated agent ID.
	// source, err := s.sources.GetByIDAndAgentID(
	//     ctx,
	//     req.GetSourceId(),
	//     agentID,
	// )
	// if err != nil {
	//     if errors.Is(err, repository.ErrNotFound) {
	//         return nil, status.Error(codes.NotFound, "source not found")
	//     }
	//     return nil, status.Error(codes.Internal, "internal error")
	// }

	// // Continue using source and agentID, not a client-supplied agent ID.
	// _ = source

	return nil, status.Error(codes.Unimplemented, "not implemented")
}

func (h *IngestionHandler) UploadChunk(ctx context.Context, req *pb.UploadChunkRequest) (*pb.UploadChunkResponse, error) {
	principal, err := agent.PrincipalFromContext(ctx)
	if err != nil {
		return nil, status.Error(codes.Unauthenticated, "unauthenticated")
	}

	// The authenticated identity is authoritative.
	_ = principal.AgentID

	return nil, status.Error(codes.Unimplemented, "not implemented")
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
