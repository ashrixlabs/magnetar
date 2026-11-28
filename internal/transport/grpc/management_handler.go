package grpc

import (
	"context"

	pb "github.com/ashrixlabs/magnetar/proto/gen"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type ManagementHandler struct {
	pb.UnimplementedManagementServiceServer
}

func NewManagementHandler() *ManagementHandler {
	return &ManagementHandler{}
}

func (h *ManagementHandler) Heartbeat(
	ctx context.Context,
	req *pb.HeartbeatRequest,
) (*pb.HeartbeatResponse, error) {
	return nil, status.Error(codes.Unimplemented, "not implemented")
}

func (h *ManagementHandler) GetConfig(
	ctx context.Context,
	req *pb.GetConfigRequest,
) (*pb.GetConfigResponse, error) {
	return nil, status.Error(codes.Unimplemented, "not implemented")
}