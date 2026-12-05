package grpc_test

import (
	"context"
	"log/slog"
	"net"
	"testing"
	"time"

	"github.com/ashrixlabs/magnetar/internal/agent"
	"github.com/ashrixlabs/magnetar/internal/ingestion"
	"github.com/ashrixlabs/magnetar/internal/ingestion/backpressure"
	"github.com/ashrixlabs/magnetar/internal/management"
	"github.com/ashrixlabs/magnetar/internal/repository"
	grpcTransport "github.com/ashrixlabs/magnetar/internal/transport/grpc"
	pb "github.com/ashrixlabs/magnetar/proto/gen"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

const bufSize = 1024 * 1024

type testGRPCServer struct {
	server     *grpcTransport.Server
	conn       *grpc.ClientConn
	credential string
}

type mockManagementService struct {
	heartbeatResult management.HeartbeatResult
	configResult    management.ConfigResult

	heartbeatAgentID string
	configAgentID    string
	knownRevision    int64

	heartbeatErr error
	configErr    error
}

func (m *mockManagementService) Heartbeat(
	_ context.Context,
	agentID string,
	appliedRevision int64,
) (management.HeartbeatResult, error) {
	m.heartbeatAgentID = agentID
	return m.heartbeatResult, m.heartbeatErr
}

func (m *mockManagementService) GetConfig(
	_ context.Context,
	agentID string,
	revision int64,
) (management.ConfigResult, error) {
	m.configAgentID = agentID
	m.knownRevision = revision
	return m.configResult, m.configErr
}

type uploadOpenerStub struct {
	called bool
	agent  string
	req    ingestion.InitUploadRequest
	result ingestion.InitUploadResult
	 uploadChunkErr error
	 finalizeParams ingestion.FinalizeUploadParams
	err    error
}

func (s *uploadOpenerStub) OpenOrResumeUpload(
	_ context.Context,
	req ingestion.InitUploadRequest,
) (ingestion.InitUploadResult, error) {
	s.called = true
	s.agent = req.AgentID
	s.req = req
	return s.result, s.err
}

func (s *uploadOpenerStub) UploadChunk(
    ctx context.Context,
    params ingestion.UploadChunkParams,
) (ingestion.UploadChunkResult, error) {
    if s.uploadChunkErr != nil {
        return ingestion.UploadChunkResult{}, s.uploadChunkErr
    }

    return ingestion.UploadChunkResult{}, nil
}

func (s *uploadOpenerStub) FinalizeUpload(
    _ context.Context,
    params ingestion.FinalizeUploadParams,
) error {
    s.finalizeParams = params
    return s.err
}

// fakeAgentAuthenticator implements interceptors.AgentAuthenticator.
type fakeAgentAuthenticator struct {
	agent             agent.Agent
	err               error
	credentialForTest string
}

// GetAgentByCredentialHash implements [grpc.AgentAuthenticator].
func (f *fakeAgentAuthenticator) GetAgentByCredentialHash(ctx context.Context, hash string) (agent.Agent, error) {
	return f.GetByCredentialHash(ctx, hash)
}

func (f *fakeAgentAuthenticator) GetByCredentialHash(
	_ context.Context,
	hash string,
) (agent.Agent, error) {
	expectedHash, err := agent.CredentialHash(f.credentialForTest)
	if err != nil {
		return agent.Agent{}, err
	}

	if hash != string(expectedHash) {
		return agent.Agent{}, repository.ErrNotFound
	}

	return f.agent, f.err
}

func (f *fakeAgentAuthenticator) UpdateLastSeen(_ context.Context, agentID string, at time.Time) error {
	f.agent.LastSeenAt = &at
	return nil
}

// Test-only credential used by the fake authenticator.
var _ = (*fakeAgentAuthenticator)(nil)

func newTestGRPCServer(t *testing.T) *testGRPCServer {
	t.Helper()

	issued, err := agent.GenerateCredential()
	if err != nil {
		t.Fatalf("generate test credential: %v", err)
	}

	agentService := &fakeAgentAuthenticator{
		agent: agent.Agent{
			ID:                  "test-agent-id",
			Name:                "test-agent",
			Status:              agent.AgentStatusActive,
			CredentialExpiresAt: time.Now().Add(30 * time.Second),
		},
		credentialForTest: issued.Plaintext,
	}
	// authenticator.credentialForTest = issued.Plaintext

	listener := bufconn.Listen(bufSize)

	// managementService := management.NewService(agentService, &mockManagementService{})

	server := grpcTransport.New(
		slog.Default(),
		agentService,
		grpcTransport.NewManagementHandler(&mockManagementService{}),
		grpcTransport.NewIngestionHandler(&uploadOpenerStub{}),
	)

	serveErr := make(chan error, 1)

	go func() {
		serveErr <- server.Serve(listener)
	}()

	conn, err := grpc.NewClient(
		"passthrough:///bufnet",
		grpc.WithContextDialer(func(
			ctx context.Context,
			address string,
		) (net.Conn, error) {
			return listener.DialContext(ctx)
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		server.Stop()
		t.Fatalf("create gRPC client: %v", err)
	}

	testServer := &testGRPCServer{
		server:     server,
		conn:       conn,
		credential: issued.Plaintext,
	}

	t.Cleanup(func() {
		_ = conn.Close()
		server.Stop()

		select {
		case <-serveErr:
		case <-time.After(5 * time.Second):
			t.Error("gRPC Serve did not return after Stop")
		}
	})

	return testServer
}

func authenticatedContext(ctx context.Context, credential string) context.Context {
	return metadata.AppendToOutgoingContext(
		ctx,
		"authorization",
		"Bearer "+credential,
	)
}

func TestGRPCServer_RejectsUnauthenticatedRequest(t *testing.T) {
	testServer := newTestGRPCServer(t)

	client := pb.NewManagementServiceClient(testServer.conn)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	_, err := client.Heartbeat(ctx, &pb.HeartbeatRequest{})

	if status.Code(err) != codes.Unauthenticated {
		t.Fatalf(
			"expected Unauthenticated, got %v",
			err,
		)
	}
}

func TestGRPCServer_ManagementServiceRegistered(t *testing.T) {
	testServer := newTestGRPCServer(t)

	client := pb.NewManagementServiceClient(testServer.conn)

	ctx, cancel := context.WithTimeout(
		context.Background(),
		5*time.Second,
	)
	defer cancel()

	ctx = authenticatedContext(ctx, testServer.credential)

	var header metadata.MD

	_, err := client.Heartbeat(
		ctx,
		&pb.HeartbeatRequest{
			AppliedConfigRevision: 1,
		},
		grpc.Header(&header),
	)

	if status.Code(err) == codes.Unimplemented {
		t.Fatalf(
			"expected Unimplemented from stub handler, got %v",
			err,
		)
	}

	requestIDs := header.Get("x-request-id")
	if len(requestIDs) != 1 || requestIDs[0] == "" {
		t.Fatalf(
			"expected x-request-id response header, got %v",
			header,
		)
	}
}

func TestGRPCServer_IngestionServiceRegistered(t *testing.T) {
	testServer := newTestGRPCServer(t)

	client := pb.NewIngestionServiceClient(testServer.conn)

	ctx, cancel := context.WithTimeout(
		context.Background(),
		5*time.Second,
	)
	defer cancel()

	ctx = authenticatedContext(ctx, testServer.credential)

	var header metadata.MD

	_, err := client.OpenOrResumeUpload(
		ctx,
		&pb.OpenOrResumeUploadRequest{
			SourceId:              "test-source",
			RelativePath:          "documents/example.pdf",
			ObservationGeneration: 1,
			ExpectedSize:          100,
			ExpectedSha256:        make([]byte, 32),
		},
		grpc.Header(&header),
	)

	if status.Code(err) == codes.Unimplemented {
		t.Fatalf(
			"expected Unimplemented from stub handler, got %v",
			err,
		)
	}

	requestIDs := header.Get("x-request-id")
	if len(requestIDs) != 1 || requestIDs[0] == "" {
		t.Fatalf(
			"expected x-request-id response header, got %v",
			header,
		)
	}
}

func TestGRPCServer_RequestIDsAreUniqueAcrossRPCs(t *testing.T) {
	testServer := newTestGRPCServer(t)

	client := pb.NewManagementServiceClient(testServer.conn)

	ctx, cancel := context.WithTimeout(
		context.Background(),
		5*time.Second,
	)
	defer cancel()

	ctx = authenticatedContext(ctx, testServer.credential)

	var firstHeader metadata.MD

	_, _ = client.Heartbeat(
		ctx,
		&pb.HeartbeatRequest{},
		grpc.Header(&firstHeader),
	)

	var secondHeader metadata.MD

	_, _ = client.Heartbeat(
		ctx,
		&pb.HeartbeatRequest{},
		grpc.Header(&secondHeader),
	)

	firstIDs := firstHeader.Get("x-request-id")
	secondIDs := secondHeader.Get("x-request-id")

	if len(firstIDs) != 1 || len(secondIDs) != 1 {
		t.Fatalf(
			"expected request IDs in both responses; first=%v second=%v",
			firstHeader,
			secondHeader,
		)
	}

	if firstIDs[0] == secondIDs[0] {
		t.Fatal("expected different request IDs for separate RPCs")
	}
}

func TestGRPCServer_GracefulStop(t *testing.T) {
	testServer := newTestGRPCServer(t)

	ctx, cancel := context.WithTimeout(
		context.Background(),
		5*time.Second,
	)
	defer cancel()

	if err := testServer.server.GracefulStop(ctx); err != nil {
		t.Fatalf("graceful stop failed: %v", err)
	}
}


func TestUploadChunk_ResourceExhaustedIncludesRetryInfo(t *testing.T) {
    retryAfter := 500 * time.Millisecond

    // Configure the handler's underlying service to reject admission.
    opener := &uploadOpenerStub{
        uploadChunkErr: backpressure.ErrUploadBackpressure,
    }

    issued, err := agent.GenerateCredential()
    if err != nil {
        t.Fatalf("generate test credential: %v", err)
    }

    agentService := &fakeAgentAuthenticator{
        agent: agent.Agent{
            ID:                  "test-agent-id",
            Name:                "test-agent",
            Status:              agent.AgentStatusActive,
            CredentialExpiresAt: time.Now().Add(30 * time.Second),
        },
        credentialForTest: issued.Plaintext,
    }

    listener := bufconn.Listen(bufSize)

    server := grpcTransport.New(
        slog.Default(),
        agentService,
        grpcTransport.NewManagementHandler(&mockManagementService{}),
        grpcTransport.NewIngestionHandler(opener),
    )

    serveErr := make(chan error, 1)

    go func() {
        serveErr <- server.Serve(listener)
    }()

    conn, err := grpc.NewClient(
        "passthrough:///bufnet",
        grpc.WithContextDialer(func(
            ctx context.Context,
            address string,
        ) (net.Conn, error) {
            return listener.DialContext(ctx)
        }),
        grpc.WithTransportCredentials(insecure.NewCredentials()),
    )
    if err != nil {
        server.Stop()
        t.Fatalf("create gRPC client: %v", err)
    }

    defer func() {
        _ = conn.Close()
        server.Stop()

        select {
        case <-serveErr:
        case <-time.After(5 * time.Second):
            t.Error("gRPC Serve did not return after Stop")
        }
    }()

    client := pb.NewIngestionServiceClient(conn)

    ctx := authenticatedContext(context.Background(), issued.Plaintext)

    _, err = client.UploadChunk(ctx, &pb.UploadChunkRequest{
        UploadSessionId: "11111111-1111-4111-8111-111111111111",
        Offset:    0,
        Data:      []byte("test chunk"),
    })

    if err == nil {
        t.Fatal("expected UploadChunk to return an error")
    }

    st := status.Convert(err)

    if st.Code() != codes.ResourceExhausted {
        t.Fatalf(
            "expected ResourceExhausted, got %s: %v",
            st.Code(),
            err,
        )
    }

    var retryInfo *errdetails.RetryInfo

    for _, detail := range st.Details() {
        info, ok := detail.(*errdetails.RetryInfo)
        if ok {
            retryInfo = info
            break
        }
    }

    if retryInfo == nil {
        t.Fatal("expected RetryInfo in gRPC error details")
    }

    gotRetryAfter := retryInfo.RetryDelay.AsDuration()

    if gotRetryAfter != retryAfter {
        t.Fatalf(
            "expected retry delay %s, got %s",
            retryAfter,
            gotRetryAfter,
        )
    }
}