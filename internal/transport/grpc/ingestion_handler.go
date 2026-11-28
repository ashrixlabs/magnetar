package grpc

import (
	"context"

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

func (h *IngestionHandler) OpenOrResumeUpload(
	ctx context.Context,
	req *pb.OpenOrResumeUploadRequest,
) (*pb.OpenOrResumeUploadResponse, error) {
	return nil, status.Error(codes.Unimplemented, "not implemented")
}

func (h *IngestionHandler) UploadChunk(
	ctx context.Context,
	req *pb.UploadChunkRequest,
) (*pb.UploadChunkResponse, error) {
	return nil, status.Error(codes.Unimplemented, "not implemented")
}

func (h *IngestionHandler) FinalizeUpload(
	ctx context.Context,
	req *pb.FinalizeUploadRequest,
) (*pb.FinalizeUploadResponse, error) {
	return nil, status.Error(codes.Unimplemented, "not implemented")
}
