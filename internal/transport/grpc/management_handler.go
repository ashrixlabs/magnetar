package grpc

import (
	"context"

	"github.com/ashrixlabs/magnetar/internal/agent"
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

func (h *ManagementHandler) Heartbeat(ctx context.Context,req *pb.HeartbeatRequest) (*pb.HeartbeatResponse, error) {
	principal, err := agent.PrincipalFromContext(ctx)
	if err != nil {
		return nil, status.Error(codes.Unauthenticated, "unauthenticated")
	}

	// The authenticated identity is authoritative.
	_ = principal.AgentID

	
	return nil, status.Error(codes.Unimplemented, "not implemented")
}



func (h *ManagementHandler) GetConfig(
	ctx context.Context,
	req *pb.GetConfigRequest,
) (*pb.GetConfigResponse, error) {
	return nil, status.Error(codes.Unimplemented, "not implemented")
}