package grpc

import (
	"context"
	"errors"
	"math"

	"github.com/ashrixlabs/magnetar/internal/agent"
	"github.com/ashrixlabs/magnetar/internal/management"
	"github.com/ashrixlabs/magnetar/internal/repository"
	pb "github.com/ashrixlabs/magnetar/proto/gen"
	"github.com/jackc/pgx/v5"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type ManagementService interface {
	Heartbeat(ctx context.Context, agentID string, appliedRevision int64) (management.HeartbeatResult, error)
	GetConfig(ctx context.Context, agentID string, knownRevision int64) (management.ConfigResult, error)
}

type ManagementHandler struct {
	pb.UnimplementedManagementServiceServer
	service ManagementService
}

func NewManagementHandler(service ManagementService) *ManagementHandler {
	return &ManagementHandler{service: service}
}

func (h *ManagementHandler) Heartbeat(ctx context.Context, req *pb.HeartbeatRequest) (*pb.HeartbeatResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "heartbeat request is required")
	}

	principal, err := agent.PrincipalFromContext(ctx)
	if err != nil {
		return nil, status.Error(codes.Unauthenticated, "authentication required")
	}

	result, err := h.service.Heartbeat(ctx, principal.AgentID, req.AppliedConfigRevision)
	if err != nil {
		return nil, mapManagementError(err)
	}

	return &pb.HeartbeatResponse{
		ServerTime:           timestamppb.New(result.ServerTime),
		LatestConfigRevision: int64(result.LatestConfigRevision),
	}, nil
}

func (h *ManagementHandler) GetConfig(ctx context.Context, req *pb.GetConfigRequest) (*pb.GetConfigResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "heartbeat request is required")
	}

	principal, err := agent.PrincipalFromContext(ctx)
	if err != nil {
		return nil, status.Error(codes.Unauthenticated, "authentication required")
	}

	if req.KnownRevision > math.MaxInt64 {
		return nil, status.Error(codes.InvalidArgument, "known revision exceeds supported range")
	}

	result, err := h.service.GetConfig(ctx, principal.AgentID, int64(req.KnownRevision))
	if err != nil {
		return nil, mapManagementError(err)
	}

	response := &pb.GetConfigResponse{
		Revision:    int64(result.Revision),
		NotModified: result.NotModified,
		UpdatedAt:   timestamppb.New(result.UpdatedAt),
	}

	if !result.NotModified {
		response.ConfigJson = result.Config
	}

	return response, nil
}

func mapManagementError(err error) error {
	switch {
	case errors.Is(err, pgx.ErrNoRows), errors.Is(err, repository.ErrNotFound):
		return status.Error(codes.NotFound, "agent not found")
	case errors.Is(err, management.ErrKnownRevisionAhead):
		return status.Error(
			codes.FailedPrecondition,
			"known configuration revision is ahead of assigned revision",
		)

	default:
		return status.Error(
			codes.Internal,
			"management operation failed",
		)
	}
}
