package integration

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"log/slog"
	"net"
	"os"
	"testing"
	"time"

	"github.com/ashrixlabs/magnetar/internal/agent"
	"github.com/ashrixlabs/magnetar/internal/config"
	"github.com/ashrixlabs/magnetar/internal/ingestion"
	"github.com/ashrixlabs/magnetar/internal/server"
	"github.com/ashrixlabs/magnetar/internal/storage/s3"
	"github.com/ashrixlabs/magnetar/internal/testutil"
	pb "github.com/ashrixlabs/magnetar/proto/gen"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
)

// Harness is a real Magnetar server (real SQLite, real staging directory,
// real S3-compatible store, real gRPC) plus an authenticated client.
//
// Tests skip unless MAGNETAR_TEST_S3_* are set.
// Tests uses sqlite unless MAGNETAR_TEST_DATABASE_URL is set
type Harness struct {
	Cfg            config.Config
	Database       testutil.TestDB
	DecoratedRepos *testutil.DecoratedRepositories //Same with the factory repo, but with error injection method
	Objects        *s3.Store
	Staging        *testutil.Staging
	Server         *server.Server
	Client         pb.IngestionServiceClient

	AgentID  string
	SourceID string

	credential string
}

func NewHarness(t *testing.T) *Harness {
	t.Helper()

	db := testutil.NewTestDB(t)        //uses sqlite if env MAGNETAR_TEST_DATABASE_URL is set
	objs := testutil.NewObjectStore(t) // skips when S3 env is not configured
	decoratedRepos := db.Decorated()
	stg := testutil.NewStaging(t)


	cfg := config.DefaultConfig()

	cfg.Database.Driver = db.DbType()
	cfg.Database.DSN = os.Getenv("MAGNETAR_TEST_DATABASE_URL")
	cfg.Storage.Bucket = os.Getenv("MAGNETAR_TEST_S3_BUCKET")
	cfg.Staging.Directory = stg.Root


	// DefaultConfig ships tiny dev limits (10s TTL, 4 KiB staging quota).
	cfg.Ingestion.UploadSessionTTL = config.Duration(10 * time.Minute)
	cfg.Ingestion.MaxChunkBytes = 64 << 10
	cfg.Ingestion.MaxStagingBytes = 256 << 20
	cfg.Ingestion.PromotionScanInterval = config.Duration(200 * time.Millisecond)



	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { _ = lis.Close() })

	runCtx, cancel := context.WithCancel(context.Background())

	srv, err := server.NewServerWithDependencies(
		runCtx, cfg, testLogger(),
		server.Dependencies{
			Repositories: decoratedRepos.Repositories(),
			ObjectStore:  objs.Store,
			Staging:      stg.Decorator(),
			CloseDB:      db.Close,
		},
		server.Options{Listener: lis},
	)
	if err != nil {
		cancel()
		_ = stg.Close()
		t.Fatalf("create server: %v", err)
	}

	runErr := make(chan error, 1)
	go func() { runErr <- srv.Run(runCtx) }()

	t.Cleanup(func() {
		cancel()
		shutdownCtx, stop := context.WithTimeout(context.Background(), 30*time.Second)
		defer stop()
		if err := srv.Shutdown(shutdownCtx); err != nil {
			t.Errorf("shutdown server: %v", err)
		}
		select {
		case err := <-runErr:
			if err != nil {
				t.Errorf("server run: %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Error("server Run did not return after shutdown")
		}
	})

	// Register an agent through the real credential service so the gRPC
	// auth interceptor accepts the bearer token.
	issued, err := agent.NewAgentService(db.Repositories().Agents, cfg.Agent).Create(context.Background(), "e2e-agent")
	if err != nil {
		t.Fatalf("create agent: %v", err)
	}
	source := db.SeedSource(t, issued.ID, 0)

	conn, err := grpc.NewClient(
		lis.Addr().String(),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("dial server: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })

	return &Harness{
		Cfg:            cfg,
		Database:       db,
		DecoratedRepos: decoratedRepos,
		Objects:        objs.Store,
		Staging:        stg,
		Server:         srv,
		Client:         pb.NewIngestionServiceClient(conn),
		AgentID:        issued.ID,
		SourceID:       source.ID,
		credential:     issued.CredentialText,
	}
}

// Ctx returns a bounded, authenticated RPC context.
func (h *Harness) Ctx(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	return metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+h.credential)
}

// Session reads the authoritative session row from the database.
func (h *Harness) Session(t *testing.T, sessionID string) ingestion.UploadSession {
	t.Helper()
	s, err := h.DecoratedRepos.UploadSessions.GetForUpload(context.Background(), ingestion.GetUploadSessionParams{
		AgentID:   h.AgentID,
		SessionID: sessionID,
	})
	if err != nil {
		t.Fatalf("load session %s: %v", sessionID, err)
	}
	return s
}


// StagingSize returns the on-disk size of a session's staging file.
func (h *Harness) StagingSize(t *testing.T, sessionID string) int64 {
	t.Helper()
	f, err := h.Staging.Decorator().Open(sessionID)
	if err != nil {
		t.Fatalf("open staging file %s: %v", sessionID, err)
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		t.Fatalf("stat staging file %s: %v", sessionID, err)
	}
	return info.Size()
}

// TestFile is a payload with its precomputed digest.
type TestFile struct {
	Path string
	Data []byte
	SHA  [32]byte
}

// NewRandomFile returns random content, so runs never collide on the
// content-addressed object key in a shared bucket.
func NewRandomFile(t *testing.T, path string, size int) TestFile {
	t.Helper()
	data := make([]byte, size)
	if _, err := rand.Read(data); err != nil {
		t.Fatalf("generate payload: %v", err)
	}
	return TestFile{Path: path, Data: data, SHA: sha256.Sum256(data)}
}

func testLogger() *slog.Logger {
	level := slog.LevelWarn
	if testing.Verbose() {
		level = slog.LevelInfo
	}
	return slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: level}))
}
