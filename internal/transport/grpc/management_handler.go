package grpc

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/ashrixlabs/magnetar/internal/agent"
	"github.com/ashrixlabs/magnetar/internal/repository"
	pb "github.com/ashrixlabs/magnetar/proto/gen"
	"github.com/jackc/pgx/v5"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type AgentService interface {
	Heartbeat(ctx context.Context, agentID string, appliedRevision int64) (agent.HeartbeatResult, error)
	GetConfig(ctx context.Context, agentID string, knownRevision int64) (agent.ConfigResult, error)
}

type ManagementHandler struct {
	pb.UnimplementedManagementServiceServer
	AgentSvc AgentService
}

func NewManagementHandler(service AgentService) *ManagementHandler {
	return &ManagementHandler{AgentSvc: service}
}

func (h *ManagementHandler) Heartbeat(ctx context.Context, req *pb.HeartbeatRequest) (*pb.HeartbeatResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "heartbeat request is required")
	}

	principal, err := agent.PrincipalFromContext(ctx)
	if err != nil {
		return nil, status.Error(codes.Unauthenticated, "authentication required")
	}

	result, err := h.AgentSvc.Heartbeat(ctx, principal.AgentID, req.AppliedConfigRevision)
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

	result, err := h.AgentSvc.GetConfig(ctx, principal.AgentID, int64(req.KnownRevision))
	if err != nil {
		return nil, mapManagementError(err)
	}

	response := &pb.GetConfigResponse{
		Revision:    int64(result.Revision),
		NotModified: result.NotModified,
		UpdatedAt:   timestamppb.New(result.UpdatedAt),
	}

	if !result.NotModified {
		// Convert to JSON
		configJSON, err := json.Marshal(result.Config)
		if err != nil {
			return nil, status.Error(codes.Internal, "failed to marshal config")
		}
		response.ConfigJson = configJSON
	}

	return response, nil
}

func mapManagementError(err error) error {
	switch {
	case errors.Is(err, pgx.ErrNoRows), errors.Is(err, repository.ErrNotFound):
		return status.Error(codes.NotFound, "agent not found")
	case errors.Is(err, agent.ErrKnownRevisionAhead):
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
