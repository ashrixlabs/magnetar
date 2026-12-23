package transport

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"math"
	"strings"

	"github.com/ashrixlabs/magnetar/internal/edge/state"
	pb "github.com/ashrixlabs/magnetar/proto/gen"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
)

type DialConfig struct {
	Address    string
	Token      string
	Plaintext  bool
	ServerName string
}

type GRPCClient struct {
	conn   *grpc.ClientConn
	ingest pb.IngestionServiceClient
	manage pb.ManagementServiceClient
}

// NewGRPCClient constructs a gRPC client.
//
// grpc.NewClient uses lazy connection establishment. A successful return
// does not guarantee that the server is reachable.
func NewGRPCClient(cfg DialConfig) (*GRPCClient, error) {
	cfg.Address = strings.TrimSpace(cfg.Address)

	if cfg.Address == "" {
		return nil, errors.New("server address is required")
	}

	auth, err := newBearerCredentials(cfg.Token, !cfg.Plaintext)
	if err != nil {
		return nil, err
	}

	var transportCredentials credentials.TransportCredentials

	if cfg.Plaintext {
		transportCredentials = insecure.NewCredentials()
	} else {
		tlsConfig := &tls.Config{
			MinVersion: tls.VersionTLS12,
			ServerName: cfg.ServerName,
		}

		transportCredentials = credentials.NewTLS(tlsConfig)
	}

	conn, err := grpc.NewClient(
		cfg.Address,
		grpc.WithTransportCredentials(transportCredentials),
		grpc.WithPerRPCCredentials(auth),
	)
	if err != nil {
		return nil, fmt.Errorf("create gRPC client: %w", err)
	}

	return &GRPCClient{
		conn:   conn,
		ingest: pb.NewIngestionServiceClient(conn),
		manage: pb.NewManagementServiceClient(conn),
	}, nil
}

func (c *GRPCClient) Close() error {
	if c == nil || c.conn == nil {
		return nil
	}
	return c.conn.Close()
}

func (c *GRPCClient) Init(ctx context.Context, r InitRequest) (InitReply, error) {
	if err := validateInitRequest(r); err != nil {
		return InitReply{}, err
	}

	res, err := c.ingest.OpenOrResumeUpload(
		ctx,
		&pb.OpenOrResumeUploadRequest{
			SourceId:              r.SourceID,
			RelativePath:          r.Path,
			ObservationGeneration: r.Generation,
			ExpectedSize:          r.Size,
			ExpectedSha256:        r.SHA256,
			SourceMtimeNs:         r.MtimeNS,
			SourceCtimeNs:         r.CtimeNS,
		},
	)
	if err != nil {
		return InitReply{}, mapError(err)
	}

	if res.GetSessionId() == "" &&
		res.GetDisposition() != pb.OpenOrResumeUploadResponse_ALREADY_COMMITTED &&
		res.GetDisposition() != pb.OpenOrResumeUploadResponse_COMMITTED_DEDUPLICATED {
		return InitReply{}, errors.New(
			"server returned an empty upload session ID",
		)
	}

	offset := res.GetDurableOffset()
	disposition := res.GetDisposition()

	return InitReply{
		SessionID: res.GetSessionId(),
		Offset:    int64(offset),
		AlreadyStored: disposition ==
			pb.OpenOrResumeUploadResponse_ALREADY_COMMITTED ||
			disposition ==
				pb.OpenOrResumeUploadResponse_COMMITTED_DEDUPLICATED,
	}, nil
}

func (c *GRPCClient) SendChunk(
	ctx context.Context,
	session string,
	offset int64,
	data []byte,
) (int64, error) {
	if strings.TrimSpace(session) == "" {
		return 0, errors.New("upload session ID is required")
	}

	if offset < 0 {
		return 0, errors.New("chunk offset cannot be negative")
	}

	if len(data) == 0 {
		return 0, errors.New("chunk data cannot be empty")
	}

	if int64(len(data)) > math.MaxInt64-offset {
		return 0, errors.New("chunk end offset overflows int64")
	}

	res, err := c.ingest.UploadChunk(
		ctx,
		&pb.UploadChunkRequest{
			UploadSessionId: session,
			Offset:          uint64(offset),
			Data:            data,
		},
	)
	if err != nil {
		return 0, mapError(err)
	}

	durableOffset := res.GetDurableOffset()
	if durableOffset > math.MaxInt64 {
		return 0, errors.New(
			"server returned an invalid durable offset",
		)
	}

	nextOffset := int64(durableOffset)
	if nextOffset < offset {
		return 0, errors.New(
			"server returned a durable offset before the submitted chunk",
		)
	}

	if nextOffset > offset+int64(len(data)) {
		return 0, errors.New(
			"server returned a durable offset beyond the submitted chunk",
		)
	}

	return nextOffset, nil
}

func (c *GRPCClient) Finalize(
	ctx context.Context,
	session string,
) error {
	if strings.TrimSpace(session) == "" {
		return errors.New("upload session ID is required")
	}

	_, err := c.ingest.FinalizeUpload(
		ctx,
		&pb.FinalizeUploadRequest{
			UploadSessionId: session,
		},
	)

	return mapError(err)
}

func (c *GRPCClient) Heartbeat(ctx context.Context, appliedRevision int64) (HeartbeatReply, error) {
	if appliedRevision < 0 {
		return HeartbeatReply{}, errors.New(
			"applied configuration revision cannot be negative",
		)
	}

	res, err := c.manage.Heartbeat(
		ctx,
		&pb.HeartbeatRequest{
			AppliedConfigRevision: appliedRevision,
		},
	)
	if err != nil {
		return HeartbeatReply{}, mapError(err)
	}

	return HeartbeatReply{
		ServerTime:           res.GetServerTime(),
		LatestConfigRevision: res.GetLatestConfigRevision(),
	}, nil
}

func (c *GRPCClient) GetConfiguration(ctx context.Context, knownRevision int64) (state.AgentConfiguration, error) {
	if knownRevision < 0 {
		return state.AgentConfiguration{}, errors.New(
			"known configuration revision cannot be negative",
		)
	}

	res, err := c.manage.GetConfig(
		ctx,
		&pb.GetConfigRequest{
			KnownRevision: knownRevision,
		},
	)
	if err != nil {
		return state.AgentConfiguration{}, mapError(err)
	}

	if res.GetRevision() < knownRevision {
		return state.AgentConfiguration{}, errors.New(
			"server returned an older configuration revision",
		)
	}

	sources := make([]state.Source, len(res.GetConfig().GetSources()))
	for i, s := range res.GetConfig().GetSources() {
		sources[i] = state.Source{
			ID:             s.GetId(),
			RootPath:       s.GetRootPathLabel(),
			Enabled:        s.GetEnabled(),
			ScanInterval:   int64(s.GetScanIntervalSec()),
			ConfigRevision: res.GetRevision(),
			UpdatedAt:      s.GetCreatedAt().AsTime().Unix(),
			MaxFileSize:    int64(s.GetMaxFileBytes()),
		}
	}

	return state.AgentConfiguration{
		Revision:  res.GetRevision(),
		Sources:   sources,
	}, nil
}

func validateInitRequest(r InitRequest) error {
	if strings.TrimSpace(r.SourceID) == "" {
		return errors.New("source ID is required")
	}

	if strings.TrimSpace(r.Path) == "" {
		return errors.New("relative path is required")
	}

	if r.Generation <= 0 {
		return errors.New("observation generation must be positive")
	}

	if r.Size < 0 {
		return errors.New("file size cannot be negative")
	}

	if len(r.SHA256) != 32 {
		return errors.New("SHA-256 digest must contain exactly 32 bytes")
	}

	return nil
}
