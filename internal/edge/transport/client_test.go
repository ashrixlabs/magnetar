package transport

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"testing"
	"time"

	pb "github.com/ashrixlabs/magnetar/proto/gen"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const testToken = "test-agent-token"

type fakeIngestionServer struct {
	pb.UnimplementedIngestionServiceServer

	initRequest   *pb.OpenOrResumeUploadRequest
	chunkRequest  *pb.UploadChunkRequest
	finalizeReq   *pb.FinalizeUploadRequest
	initResponse  *pb.OpenOrResumeUploadResponse
	chunkResponse *pb.UploadChunkResponse

	initError     error
	chunkError    error
	finalizeError error
}

func (s *fakeIngestionServer) OpenOrResumeUpload(
	ctx context.Context,
	req *pb.OpenOrResumeUploadRequest,
) (*pb.OpenOrResumeUploadResponse, error) {
	if err := checkAuthorization(ctx); err != nil {
		return nil, err
	}

	s.initRequest = req

	if s.initError != nil {
		return nil, s.initError
	}

	if s.initResponse != nil {
		return s.initResponse, nil
	}

	return &pb.OpenOrResumeUploadResponse{
		SessionId:     "session-123",
		DurableOffset: 0,
	}, nil
}

func (s *fakeIngestionServer) UploadChunk(
	ctx context.Context,
	req *pb.UploadChunkRequest,
) (*pb.UploadChunkResponse, error) {
	if err := checkAuthorization(ctx); err != nil {
		return nil, err
	}

	s.chunkRequest = req

	if s.chunkError != nil {
		return nil, s.chunkError
	}

	if s.chunkResponse != nil {
		return s.chunkResponse, nil
	}

	return &pb.UploadChunkResponse{
		DurableOffset: req.GetOffset() + uint64(len(req.GetData())),
	}, nil
}

func (s *fakeIngestionServer) FinalizeUpload(
	ctx context.Context,
	req *pb.FinalizeUploadRequest,
) (*pb.FinalizeUploadResponse, error) {
	if err := checkAuthorization(ctx); err != nil {
		return nil, err
	}

	s.finalizeReq = req

	if s.finalizeError != nil {
		return nil, s.finalizeError
	}

	return &pb.FinalizeUploadResponse{}, nil
}

type fakeManagementServer struct {
	pb.UnimplementedManagementServiceServer

	heartbeatRequest *pb.HeartbeatRequest
	configRequest    *pb.GetConfigRequest

	heartbeatResponse *pb.HeartbeatResponse
	configResponse    *pb.GetConfigResponse

	heartbeatError error
	configError    error
}

func (s *fakeManagementServer) Heartbeat(
	ctx context.Context,
	req *pb.HeartbeatRequest,
) (*pb.HeartbeatResponse, error) {
	if err := checkAuthorization(ctx); err != nil {
		return nil, err
	}

	s.heartbeatRequest = req

	if s.heartbeatError != nil {
		return nil, s.heartbeatError
	}

	if s.heartbeatResponse != nil {
		return s.heartbeatResponse, nil
	}

	return &pb.HeartbeatResponse{
		ServerTime:           timestamppb.Now(),
		LatestConfigRevision: 12,
	}, nil
}

func (s *fakeManagementServer) GetConfig(
	ctx context.Context,
	req *pb.GetConfigRequest,
) (*pb.GetConfigResponse, error) {
	if err := checkAuthorization(ctx); err != nil {
		return nil, err
	}

	s.configRequest = req

	if s.configError != nil {
		return nil, s.configError
	}

	if s.configResponse != nil {
		return s.configResponse, nil
	}

	return &pb.GetConfigResponse{
		Revision:   12,
		Config:   &pb.Config{
			Sources: []*pb.Source{
				&pb.Source{
					Id: "source-1",
					RootPathLabel: "documents",
					Enabled: true,
					ScanIntervalSec: 60,
					MaxFileBytes: 1024,
				},
			},
		},
		UpdatedAt:  timestamppb.Now(),
	}, nil
}

func checkAuthorization(ctx context.Context) error {
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return status.Error(codes.Unauthenticated, "missing metadata")
	}

	values := md.Get("authorization")
	if len(values) != 1 || values[0] != "Bearer "+testToken {
		return status.Error(codes.Unauthenticated, "invalid authorization")
	}

	return nil
}

type testServer struct {
	address  string
	server   *grpc.Server
	listener net.Listener

	ingestion  *fakeIngestionServer
	management *fakeManagementServer
}

func startTestServer(t *testing.T) *testServer {
	t.Helper()

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}

	server := grpc.NewServer()

	ingestion := &fakeIngestionServer{}
	management := &fakeManagementServer{}

	pb.RegisterIngestionServiceServer(server, ingestion)
	pb.RegisterManagementServiceServer(server, management)

	ts := &testServer{
		address:    listener.Addr().String(),
		server:     server,
		listener:   listener,
		ingestion:  ingestion,
		management: management,
	}

	go func() {
		_ = server.Serve(listener)
	}()

	t.Cleanup(func() {
		server.Stop()
		_ = listener.Close()
	})

	return ts
}

func newTestClient(t *testing.T, address string) *GRPCClient {
	t.Helper()

	c, err := NewGRPCClient(DialConfig{
		Address:   address,
		Token:     testToken,
		Plaintext: true,
	})
	if err != nil {
		t.Fatalf("create client: %v", err)
	}

	t.Cleanup(func() {
		_ = c.Close()
	})

	return c
}

func TestGRPCClientInit(t *testing.T) {
	ts := startTestServer(t)
	c := newTestClient(t, ts.address)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	req := InitRequest{
		SourceID:   "source-1",
		Path:       "documents/report.pdf",
		Generation: 3,
		Size:       1024,
		SHA256:     []byte(fmt.Sprintf("%s", bytes.Repeat([]byte{'X'}, 32))),
		MtimeNS:    1000,
		CtimeNS:    2000,
	}

	reply, err := c.Init(ctx, req)
	if err != nil {
		t.Fatalf("Init: %v", err)
	}

	if reply.SessionID != "session-123" {
		t.Fatalf("unexpected session ID: %q", reply.SessionID)
	}

	if reply.Offset != 0 {
		t.Fatalf("unexpected offset: %d", reply.Offset)
	}

	if reply.AlreadyStored {
		t.Fatal("expected AlreadyStored=false")
	}

	got := ts.ingestion.initRequest
	if got == nil {
		t.Fatal("server did not receive Init request")
	}

	if got.GetSourceId() != req.SourceID {
		t.Fatalf("source ID: got %q, want %q", got.GetSourceId(), req.SourceID)
	}

	if got.GetRelativePath() != req.Path {
		t.Fatalf("path: got %q, want %q", got.GetRelativePath(), req.Path)
	}

	if got.GetObservationGeneration() != req.Generation {
		t.Fatalf("generation: got %d, want %d",
			got.GetObservationGeneration(), req.Generation)
	}

	if got.GetExpectedSize() != req.Size {
		t.Fatalf("size: got %d, want %d", got.GetExpectedSize(), req.Size)
	}

	if !bytes.Equal(got.GetExpectedSha256(), req.SHA256) {
		t.Fatalf("SHA256: got %q, want %q", got.GetExpectedSha256(), req.SHA256)
	}

	if got.GetSourceMtimeNs() != req.MtimeNS {
		t.Fatalf("mtime: got %d, want %d", got.GetSourceMtimeNs(), req.MtimeNS)
	}

	if got.GetSourceCtimeNs() != req.CtimeNS {
		t.Fatalf("ctime: got %d, want %d", got.GetSourceCtimeNs(), req.CtimeNS)
	}
}

func TestGRPCClientInitAlreadyCommitted(t *testing.T) {
	ts := startTestServer(t)

	ts.ingestion.initResponse = &pb.OpenOrResumeUploadResponse{
		SessionId:     "session-committed",
		DurableOffset: 1024,
		Disposition:   pb.OpenOrResumeUploadResponse_ALREADY_COMMITTED,
	}

	c := newTestClient(t, ts.address)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	reply, err := c.Init(ctx, InitRequest{
		SourceID:   "source-1",
		Path:       "report.pdf",
		Generation: 1,
		Size:       1024,
		SHA256:     []byte(fmt.Sprintf("%s", bytes.Repeat([]byte{'X'}, 32))),
	})
	if err != nil {
		t.Fatalf("Init: %v", err)
	}

	if !reply.AlreadyStored {
		t.Fatal("expected AlreadyStored=true")
	}

	if reply.Offset != 1024 {
		t.Fatalf("offset: got %d, want 1024", reply.Offset)
	}
}

func TestGRPCClientSendChunk(t *testing.T) {
	ts := startTestServer(t)
	c := newTestClient(t, ts.address)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	data := []byte("magnetar chunk")

	offset, err := c.SendChunk(ctx, "session-123", 4096, data)
	if err != nil {
		t.Fatalf("SendChunk: %v", err)
	}

	want := int64(4096 + len(data))
	if offset != want {
		t.Fatalf("durable offset: got %d, want %d", offset, want)
	}

	got := ts.ingestion.chunkRequest
	if got == nil {
		t.Fatal("server did not receive chunk")
	}

	if got.GetUploadSessionId() != "session-123" {
		t.Fatalf("session: got %q", got.GetUploadSessionId())
	}

	if got.GetOffset() != 4096 {
		t.Fatalf("offset: got %d, want 4096", got.GetOffset())
	}

	if string(got.GetData()) != string(data) {
		t.Fatalf("data mismatch: got %q, want %q", got.GetData(), data)
	}
}

func TestGRPCClientFinalize(t *testing.T) {
	ts := startTestServer(t)
	c := newTestClient(t, ts.address)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := c.Finalize(ctx, "session-123"); err != nil {
		t.Fatalf("Finalize: %v", err)
	}

	if ts.ingestion.finalizeReq == nil {
		t.Fatal("server did not receive finalize request")
	}

	if got := ts.ingestion.finalizeReq.GetUploadSessionId(); got != "session-123" {
		t.Fatalf("session: got %q, want session-123", got)
	}
}

func TestGRPCClientHeartbeat(t *testing.T) {
	ts := startTestServer(t)
	c := newTestClient(t, ts.address)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	reply, err := c.Heartbeat(ctx, 7)
	if err != nil {
		t.Fatalf("Heartbeat: %v", err)
	}

	if reply.LatestConfigRevision != 12 {
		t.Fatalf("latest revision: got %d, want 12",
			reply.LatestConfigRevision)
	}

	if ts.management.heartbeatRequest == nil {
		t.Fatal("server did not receive heartbeat")
	}

	if got := ts.management.heartbeatRequest.GetAppliedConfigRevision(); got != 7 {
		t.Fatalf("applied revision: got %d, want 7", got)
	}
}

func TestGRPCClientGetConfiguration(t *testing.T) {
	ts := startTestServer(t)
	c := newTestClient(t, ts.address)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	reply, err := c.GetConfiguration(ctx, 9)
	if err != nil {
		t.Fatalf("GetConfiguration: %v", err)
	}

	if reply.Revision != 12 {
		t.Fatalf("revision: got %d, want 12", reply.Revision)
	}

	if string(reply.Sources[0].ID) != "source-1" {
		t.Fatalf("config: got %s", reply.Sources[0].ID)
	}

	if ts.management.configRequest == nil {
		t.Fatal("server did not receive config request")
	}

	if got := ts.management.configRequest.GetKnownRevision(); got != 9 {
		t.Fatalf("known revision: got %d, want 9", got)
	}
}

func TestGRPCClientAuthenticationFailure(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}

	server := grpc.NewServer()
	pb.RegisterIngestionServiceServer(server, &fakeIngestionServer{})
	go func() {
		_ = server.Serve(listener)
	}()

	t.Cleanup(func() {
		server.Stop()
		_ = listener.Close()
	})

	c, err := NewGRPCClient(DialConfig{
		Address:   listener.Addr().String(),
		Token:     "wrong-token",
		Plaintext: true,
	})
	if err != nil {
		t.Fatalf("create client: %v", err)
	}
	defer c.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	_, err = c.Init(ctx, InitRequest{
		SourceID:   "source-1",
		Path:       "report.pdf",
		Generation: 1,
		Size:       10,
		SHA256:     []byte(fmt.Sprintf("%s", bytes.Repeat([]byte{'X'}, 32))),
	})

	if err == nil {
		t.Fatal("expected authentication error")
	}

	if !errors.Is(err, ErrPaused) {
		t.Fatalf("expected ErrPaused, got %v", err)
	}
}

func TestGRPCClientUnavailable(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}

	address := listener.Addr().String()
	_ = listener.Close()

	c := newTestClient(t, address)

	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()

	_, err = c.Heartbeat(ctx, 0)
	if err == nil {
		t.Fatal("expected unavailable error")
	}

	if !errors.Is(err, ErrUnavailable) && !errors.Is(err, ErrTimeout) {
		t.Fatalf("expected ErrUnavailable or ErrTimeout, got %v", err)
	}
}
