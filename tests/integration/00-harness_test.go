package integration

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"uuid"

	"github.com/ashrixlabs/magnetar/internal/agent"
	"github.com/ashrixlabs/magnetar/internal/background/cleanup"
	"github.com/ashrixlabs/magnetar/internal/config"
	"github.com/ashrixlabs/magnetar/internal/ingestion"
	"github.com/ashrixlabs/magnetar/internal/repository"
	"github.com/ashrixlabs/magnetar/internal/server"
	"github.com/ashrixlabs/magnetar/internal/storage/s3"
	"github.com/ashrixlabs/magnetar/internal/storage/staging"
	"github.com/ashrixlabs/magnetar/internal/testutil"
	pb "github.com/ashrixlabs/magnetar/proto/gen"
	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
)

const AdminHash = "$argon2i$v=19$m=16,t=2,p=1$MWF3RmpvSEREbVZleDBLT0FpNiswdz09$aWAj74cwzpW219flmuEqzQ"
const lcChunk = 16 * 1024 // 100_003-byte files = 6 full chunks + a short tail

var errInjected = errors.New("injected failure")
var errS3Down = errors.New("injected: object storage unavailable")

// Fail fast if any test fails in the steps
func stepper(t *testing.T) func(string, func(*testing.T)) {
	return func(name string, fn func(*testing.T)) {
		t.Helper()
		if !t.Run(name, fn) {
			t.FailNow()
		}
	}
}

func Eventually(t *testing.T, timeout time.Duration, what string, cond func() bool) {
	t.Helper()
	for deadline := time.Now().Add(timeout); time.Now().Before(deadline); {
		if cond() {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("timed out after %s waiting for %s", timeout, what)
}

// Harness is a real Magnetar server (real SQLite, real staging directory,
// real S3-compatible store, real gRPC) plus an authenticated client.
//
// Tests skip unless MAGNETAR_TEST_S3_* are set.
// Tests uses sqlite unless MAGNETAR_TEST_DATABASE_URL is set
type Harness struct {
	t              *testing.T // ROOT test: for anything that must outlive a subtest
	Cfg            config.Config
	Database       testutil.TestDB
	DecoratedRepos *testutil.DecoratedRepositories //Same with the factory repo, but with error injection method
	Objects        *s3.Store
	ObjectsDec     *testutil.ObjectStoreDecorator // S3 fault injection; survives Restart
	Staging        *testutil.Staging
	StagingDec     *testutil.StagingDecorator
	Server         *server.Server
	Client         pb.IngestionServiceClient
	conn           *grpc.ClientConn

	listeners []net.Listener

	srvOpts server.Options

	AgentID  string
	SourceID string

	credential string

	listenAddr string
	stopServer func() error // idempotent; returns the shutdown error
}

func setEnvDefault(key, val string) {
	if _, ok := os.LookupEnv(key); !ok {
		_ = os.Setenv(key, val)
	}
}

func NewHarness(t *testing.T) *Harness {
	t.Helper()
	// setEnvDefault("MAGNETAR_TEST_DATABASE_URL", "postgres://postgres:12345678@localhost:5432/magnetar_test?sslmode=disable")
	setEnvDefault("MAGNETAR_TEST_DATABASE_URL", "")
	setEnvDefault("MAGNETAR_TEST_S3_ENDPOINT", "http://localhost:9000")
	setEnvDefault("MAGNETAR_TEST_S3_BUCKET", "magnetar-test")
	setEnvDefault("MAGNETAR_TEST_S3_ACCESS_KEY", "admin")
	setEnvDefault("MAGNETAR_TEST_S3_SECRET_KEY", "password123")

	db := testutil.NewTestDB(t) // uses sqlite if MAGNETAR_TEST_DATABASE_URL is empty

	objs := testutil.NewObjectStore(t) // skips when S3 env is not configured
	decoratedRepos := db.Decorated()
	stg := testutil.NewStaging(t)

	cfg := config.DefaultConfig()
	cfg.Database.Driver = db.DbType()
	cfg.Database.DSN = "test"
	cfg.Storage.Bucket = os.Getenv("MAGNETAR_TEST_S3_BUCKET")
	cfg.Staging.Directory = stg.Root
	// DefaultConfig ships tiny dev limits (10s TTL, 4 KiB staging quota).
	cfg.Ingestion.UploadSessionTTL = config.Duration(10 * time.Minute)
	cfg.Ingestion.MaxChunkBytes = 64 << 10
	cfg.Ingestion.MaxStagingBytes = 256 << 20
	cfg.Ingestion.PromotionScanInterval = config.Duration(200 * time.Millisecond)

	h := &Harness{
		t:              t,
		Cfg:            cfg,
		Database:       db,
		Objects:        objs.Store,
		ObjectsDec:     objs.Decorator(),
		DecoratedRepos: decoratedRepos,
		Staging:        stg,
		StagingDec:     stg.Decorator(),
		srvOpts:        server.Options{DisableReconciliation: false, AdminPassHash: AdminHash},
	}

	h.stopServer = func() error { return nil }

	t.Cleanup(func() { // client first, then server; fixtures clean up after us
		h.disconnectClient()
		if err := h.stopServer(); err != nil {
			t.Errorf("server shutdown: %v", err)
		}
		for _, lis := range h.listeners {
			_ = lis.Close()
		}
	})

	// Register an agent through the real credential service so the gRPC
	// auth interceptor accepts the bearer token.
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	issued, err := agent.NewAgentService(
		db.Repositories().Agents,
		db.Repositories().AgentConfigs,
		10*time.Hour,
	).Create(ctx, "e2e-agent")
	if err != nil {
		t.Fatalf("create agent: %v", err)
	}
	source := db.SeedSource(t, issued.ID, 0)

	h.AgentID, h.SourceID, h.credential = issued.ID, source.ID, issued.CredentialText
	h.startServer(t, h.listen(t))

	return h
}

// listen binds a fresh ephemeral port. Its cleanup is registered on the ROOT
// test: a cleanup on a subtest would close the live listener when that step ends.
func (h *Harness) listen(t *testing.T) net.Listener {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	h.listenAddr = lis.Addr().String()
	h.listeners = append(h.listeners, lis)
	return lis
}

func (h *Harness) disconnectClient() {
	if h.conn != nil {
		_ = h.conn.Close()
		h.conn = nil
	}
}

func (h *Harness) connectClient(t *testing.T) {
	t.Helper()
	h.disconnectClient()
	conn, err := grpc.NewClient(h.listenAddr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithConnectParams(grpc.ConnectParams{ // default backoff grows to 2 minutes
			Backoff:           backoff.Config{BaseDelay: 50 * time.Millisecond, Multiplier: 1.5, MaxDelay: 500 * time.Millisecond},
			MinConnectTimeout: 2 * time.Second,
		}))
	if err != nil {
		t.Fatalf("dial server: %v", err)
	}
	h.conn = conn
	h.Client = pb.NewIngestionServiceClient(conn)
}

// TryStart builds and runs a server on lis. prepare may install faults on the
// fresh decorators BEFORE recovery runs. On error nothing is serving, lis is
// still open, and the database/staging fixtures stay open for another attempt.
func (h *Harness) TryStart(t *testing.T, lis net.Listener) error {
	t.Helper()
	opts := h.srvOpts
	opts.Listener = lis

	runCtx, cancel := context.WithCancel(context.Background())
	srv, err := server.NewServerWithDependencies(runCtx, h.Cfg, testLogger(),
		server.Dependencies{
			Repositories: h.DecoratedRepos.Repositories(),
			ObjectStore:  h.ObjectsDec,
			Staging:      h.StagingDec,
			CloseDB:      h.Database.Close,
		}, opts)
	if err != nil {
		cancel()
		return err
	}
	h.Server = srv

	runErr := make(chan error, 1)
	go func() { runErr <- srv.Run(runCtx) }()

	select {
	case <-srv.Ready():
	case err := <-runErr:
		cancel()
		_ = srv.Shutdown(context.Background())
		return err
	}

	var once sync.Once
	var stopErr error
	h.stopServer = func() error { // captures no *testing.T: safe from any cleanup
		once.Do(func() {
			cancel()
			sctx, stop := context.WithTimeout(context.Background(), 30*time.Second)
			defer stop()
			if err := srv.Shutdown(sctx); err != nil {
				stopErr = errors.Join(stopErr, fmt.Errorf("shutdown: %w", err))
			}
			select {
			case err := <-runErr:
				if err != nil {
					stopErr = errors.Join(stopErr, fmt.Errorf("run: %w", err))
				}
			case <-time.After(5 * time.Second):
				stopErr = errors.Join(stopErr, errors.New("Run did not return after shutdown"))
			}
		})
		return stopErr
	}
	return nil
}

func (h *Harness) startServer(t *testing.T, lis net.Listener) {
	t.Helper()
	if err := h.TryStart(t, lis); err != nil {
		t.Fatalf("create server: %v", err)
	}
	h.connectClient(t)
}

// StopAndReopen stops the server (it closes DB and staging), reopens both, and
// returns a listener on a FRESH port. Nothing serves afterwards and the client
// is disconnected, so nothing redials a dead address while the server is down.
func (h *Harness) StopAndReopen(t *testing.T) net.Listener {
	t.Helper()
	h.disconnectClient()
	if err := h.stopServer(); err != nil {
		t.Fatalf("stop server: %v", err)
	}
	h.Database.Reopen(t)
	h.Staging.Reopen(t)
	h.DecoratedRepos = h.Database.Decorated()
	h.StagingDec = h.Staging.Decorator()
	return h.listen(t)
}

// Restart is a graceful restart, not a crash (plan principle 4).
func (h *Harness) Restart(t *testing.T) {
	t.Helper()
	h.startServer(t, h.StopAndReopen(t))
}

// AssertNotServing proves a valid RPC is not answered, using a throwaway
// connection so the main client's backoff state cannot interfere.
func (h *Harness) AssertNotServing(t *testing.T) {
	t.Helper()
	conn, err := grpc.NewClient(h.listenAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
	defer cancel()
	ctx = metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+h.credential)

	probe := NewRandomFile(t, "docs/probe.bin", 10)
	_, err = pb.NewIngestionServiceClient(conn).OpenOrResumeUpload(ctx, &pb.OpenOrResumeUploadRequest{
		SourceId: h.SourceID, RelativePath: probe.Path, ObservationGeneration: 1,
		ExpectedSize: int64(len(probe.Data)), ExpectedSha256: probe.SHA[:],
		SourceMtimeNs: 1_700_000_000_000_000_000, SourceCtimeNs: 1_700_000_000_000_000_001,
	}) // no WaitForReady: fail fast
	if err == nil {
		t.Fatal("server answered an RPC after failed startup recovery")
	}
}

// Ctx returns a bounded, authenticated RPC context.
func (h *Harness) Ctx(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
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

func (h *Harness) OpenUpload(t *testing.T, ctx context.Context, f TestFile, gen int64) *pb.OpenOrResumeUploadResponse {
	t.Helper()

	resp, err := h.Client.OpenOrResumeUpload(ctx, &pb.OpenOrResumeUploadRequest{
		SourceId:              h.SourceID,
		RelativePath:          f.Path,
		ObservationGeneration: gen,
		ExpectedSize:          int64(len(f.Data)),
		ExpectedSha256:        f.SHA[:],
		SourceMtimeNs:         1_700_000_000_000_000_000,
		SourceCtimeNs:         1_700_000_000_000_000_001,
	}, grpc.WaitForReady(true))

	if err != nil {
		t.Fatalf("OpenOrResumeUpload(%s, gen %d): %v", f.Path, gen, err)
	}
	return resp
}

func (h *Harness) SendChunk(ctx context.Context, sid string, f TestFile, off, end int) (*pb.UploadChunkResponse, error) {
	return h.Client.UploadChunk(ctx, &pb.UploadChunkRequest{
		UploadSessionId: sid,
		Offset:          uint64(off),
		Data:            f.Data[off:end],
	}, grpc.WaitForReady(true))
}

// UploadRange sends f.Data[from:to] and requires each chunk to be a fresh,
// durably acknowledged write.
func (h *Harness) UploadRange(t *testing.T, ctx context.Context, sid string, f TestFile, from, to int) {
	t.Helper()
	for off := from; off < to; {
		end := min(off+lcChunk, to)
		resp, err := h.SendChunk(ctx, sid, f, off, end)
		if err != nil {
			t.Fatalf("UploadChunk at offset %d: %v", off, err)
		}
		if resp.GetDuplicate() || resp.GetDurableOffset() != uint64(end) {
			t.Fatalf("offset %d: duplicate=%v ack=%d, want fresh ack %d",
				off, resp.GetDuplicate(), resp.GetDurableOffset(), end)
		}
		off = end
	}
}

func (h *Harness) UploadAll(t *testing.T, ctx context.Context, f TestFile) string {
	t.Helper()
	sid := h.OpenUpload(t, ctx, f, 1).GetSessionId()
	h.UploadRange(t, ctx, sid, f, 0, len(f.Data))
	return sid
}

func (h *Harness) Finalize(ctx context.Context, sid string) error {
	_, err := h.Client.FinalizeUpload(ctx, &pb.FinalizeUploadRequest{UploadSessionId: sid},
		grpc.WaitForReady(true))
	return err
}

func (h *Harness) FinalizeConcurrently(t *testing.T, ctx context.Context, sid string, n int) {
	t.Helper()
	var wg sync.WaitGroup
	errs := make([]error, n)
	for i := range n {
		wg.Add(1)
		go func() { defer wg.Done(); errs[i] = h.Finalize(ctx, sid) }()
	}
	wg.Wait()
	for i, err := range errs {
		if err != nil {
			t.Errorf("finalize #%d: %v", i, err)
		}
	}
	if t.Failed() {
		t.FailNow()
	}
}

func (h *Harness) ObjectKey(t *testing.T, f TestFile) string {
	t.Helper()
	key, err := s3.ObjectKey(f.SHA[:])
	if err != nil {
		t.Fatalf("object key: %v", err)
	}
	return key
}

// ObjectPresent reports whether a verified object (right size and SHA) exists.
func (h *Harness) ObjectPresent(t *testing.T, ctx context.Context, f TestFile) bool {
	t.Helper()
	ok, err := h.Objects.Verify(ctx, h.ObjectKey(t, f), f.SHA[:], int64(len(f.Data)))
	if err != nil {
		t.Fatalf("verify object: %v", err)
	}
	return ok
}

func (h *Harness) ObjectBytes(t *testing.T, ctx context.Context, key string) []byte {
	t.Helper()
	body, err := h.Objects.Get(ctx, key)
	if err != nil {
		t.Fatalf("get object %s: %v", key, err)
	}
	defer body.Close()
	data, err := io.ReadAll(body)
	if err != nil {
		t.Fatalf("read object %s: %v", key, err)
	}
	return data
}

// CleanupObject removes the content-addressed object when the test ends.
func (h *Harness) CleanupObject(t *testing.T, f TestFile) {
	key := h.ObjectKey(t, f)
	h.t.Cleanup(func() { _ = h.Objects.Delete(context.Background(), key) })
}

// AssertProgress: DB offset, and bytes on disk, both equal want.
func (h *Harness) AssertProgress(t *testing.T, sid string, want int64) {
	t.Helper()
	if got := h.Session(t, sid).DurableOffset; got != want {
		t.Fatalf("database durable_offset = %d, want %d", got, want)
	}
	if got := h.StagingSize(t, sid); got != want {
		t.Fatalf("staging file size = %d, want %d", got, want)
	}
}

func (h *Harness) AssertVersionCount(t *testing.T, ctx context.Context, f TestFile, want int) {
	t.Helper()
	versions, err := h.DecoratedRepos.Versions.ListByPath(ctx, h.SourceID, f.Path, 10)
	if err != nil {
		t.Fatalf("list versions: %v", err)
	}
	if len(versions) != want {
		t.Fatalf("versions of %s = %d, want %d", f.Path, len(versions), want)
	}
}

func (h *Harness) AssertNoLogicalCommit(t *testing.T, ctx context.Context, f TestFile) {
	t.Helper()
	if _, err := h.DecoratedRepos.Versions.GetLatest(ctx, h.SourceID, f.Path); !errors.Is(err, repository.ErrNotFound) {
		t.Fatalf("latest version of %s: err = %v, want ErrNotFound", f.Path, err)
	}
	if _, err := h.DecoratedRepos.ContentObjects.GetBySHA256(ctx, f.SHA[:]); !errors.Is(err, repository.ErrNotFound) {
		t.Fatalf("content object: err = %v, want ErrNotFound", err)
	}
}

func (h *Harness) AssertStaged(t *testing.T, sid string, wantCode string) {
	t.Helper()
	s := h.Session(t, sid)
	if s.State != ingestion.UploadStateStaged {
		t.Fatalf("session state = %s, want STAGED (retryable)", s.State)
	}
	if wantCode != "" && (s.LastErrorCode == nil || *s.LastErrorCode != wantCode) {
		t.Fatalf("last_error_code = %v, want %s", s.LastErrorCode, wantCode)
	}
}

// failCommitOnce makes the first version commit fail, i.e. after S3 upload.
func (h *Harness) failCommitOnce() {
	repo := h.DecoratedRepos.Versions
	real := repo.IngestedVersionRepository
	var failed atomic.Bool
	repo.CommitFn = func(ctx context.Context, p ingestion.CommitVersionParams) error {
		if failed.CompareAndSwap(false, true) {
			return errInjected
		}
		return real.Commit(ctx, p)
	}
}

func (h *Harness) StagingSizeOrZero(t *testing.T, sid string) int64 {
	t.Helper()
	f, err := h.Staging.FS.Open(sid)
	if errors.Is(err, os.ErrNotExist) || errors.Is(err, staging.ErrStagingFileMissing) {
		return 0
	}
	if err != nil {
		t.Fatalf("open staging file: %v", err)
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		t.Fatalf("stat staging file: %v", err)
	}
	return info.Size()
}

// CreateOrphan writes a staging file that no database session refers to.
func (h *Harness) CreateOrphan(t *testing.T, size int) string {
	t.Helper()
	id := uuid.New().String()
	f, err := h.Staging.FS.Create(id)
	if err != nil {
		t.Fatalf("create orphan staging file: %v", err)
	}
	if size > 0 {
		if _, err := f.WriteAt(bytes.Repeat([]byte{0xAB}, size), 0); err != nil {
			t.Fatalf("write orphan: %v", err)
		}
	}
	_ = f.Sync()
	_ = f.Close()
	return id
}

func (h *Harness) StagingPrefixEquals(t *testing.T, sid string, f TestFile, n int) {
	t.Helper()
	file, err := h.Staging.FS.Open(sid)
	if err != nil {
		t.Fatalf("open staging file: %v", err)
	}
	defer file.Close()
	got := make([]byte, n)
	if _, err := file.ReadAt(got, 0); err != nil && !errors.Is(err, io.EOF) {
		t.Fatalf("read staging file: %v", err)
	}
	if !bytes.Equal(got, f.Data[:n]) {
		t.Fatalf("first %d staged bytes differ from the source", n)
	}
}

// StagingSize returns the on-disk size of a session's staging file.
func (h *Harness) StagingSize(t *testing.T, sessionID string) int64 {
	t.Helper()
	f, err := h.StagingDec.Open(sessionID)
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

// StagingDigest returns "absent" or "<size> bytes sha=<prefix>".
func (h *Harness) StagingDigest(t *testing.T, sid string) string {
	t.Helper()
	f, err := h.Staging.FS.Open(sid)
	if errors.Is(err, os.ErrNotExist) || errors.Is(err, staging.ErrStagingFileMissing) {
		return "absent"
	}
	if err != nil {
		t.Fatalf("open staging file %s: %v", sid, err)
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		t.Fatalf("stat staging file %s: %v", sid, err)
	}
	sum := sha256.New()
	if _, err := io.Copy(sum, io.NewSectionReader(f, 0, info.Size())); err != nil {
		t.Fatalf("hash staging file %s: %v", sid, err)
	}
	return fmt.Sprintf("%d bytes sha=%x", info.Size(), sum.Sum(nil)[:6])
}

// FailNextOffsetCommit fails the next AdvanceOffset once, i.e. after the chunk
// bytes were already written and synced to staging.
func (h *Harness) FailNextOffsetCommit() {
	repo := h.DecoratedRepos.UploadSessions
	real := repo.UploadSessionRepository
	var failed atomic.Bool
	repo.AdvanceOffsetFn = func(ctx context.Context, p ingestion.AdvanceUploadOffsetParams, now time.Time) error {
		if failed.CompareAndSwap(false, true) {
			return errInjected
		}
		return real.AdvanceOffset(ctx, p, now)
	}
}

// InstallS3Switch lets a test take object storage up and down. Flip the
// returned flag; never reassign the hook while the scheduler is running.
func (h *Harness) InstallS3Switch() *atomic.Bool {
	var down atomic.Bool
	h.ObjectsDec.VerifyFn = func(ctx context.Context, key string, sha []byte, size int64) (bool, error) {
		if down.Load() {
			return false, errS3Down
		}
		return h.Objects.Verify(ctx, key, sha, size)
	}
	return &down
}

func (h *Harness) FinishAndVerify(t *testing.T, ctx context.Context, sid string, f TestFile, wantGen int64) {
	t.Helper()
	if _, err := h.Client.FinalizeUpload(ctx, &pb.FinalizeUploadRequest{UploadSessionId: sid},
		grpc.WaitForReady(true)); err != nil {
		t.Fatalf("FinalizeUpload: %v", err)
	}
	h.VerifyCommitted(t, ctx, sid, f, wantGen)
}

// VerifyCommitted checks session, version, content object and stored bytes.
func (h *Harness) VerifyCommitted(t *testing.T, ctx context.Context, sid string, f TestFile, wantGen int64) {
	t.Helper()
	if got := h.Session(t, sid).State; got != ingestion.UploadStateCommitted {
		t.Fatalf("session state = %s, want COMMITTED", got)
	}
	v, err := h.DecoratedRepos.Versions.GetLatest(ctx, h.SourceID, f.Path)
	if err != nil {
		t.Fatalf("latest version: %v", err)
	}
	if v.ObservationGeneration != wantGen || v.SizeBytes != int64(len(f.Data)) ||
		!bytes.Equal(v.ContentSHA256, f.SHA[:]) {
		t.Fatalf("version = gen %d, %d bytes, sha %x; want gen %d, %d bytes, sha %x",
			v.ObservationGeneration, v.SizeBytes, v.ContentSHA256, wantGen, len(f.Data), f.SHA)
	}
	content, err := h.DecoratedRepos.ContentObjects.GetBySHA256(ctx, f.SHA[:])
	if err != nil {
		t.Fatalf("content object: %v", err)
	}
	h.t.Cleanup(func() { _ = h.Objects.Delete(context.Background(), content.ObjectKey) })

	body, err := h.Objects.Get(ctx, content.ObjectKey)
	if err != nil {
		t.Fatalf("get object: %v", err)
	}
	defer body.Close()
	stored, err := io.ReadAll(body)
	if err != nil {
		t.Fatalf("read object: %v", err)
	}
	if !bytes.Equal(stored, f.Data) {
		t.Fatalf("stored object differs from source (%d vs %d bytes)", len(stored), len(f.Data))
	}
}

func (h *Harness) CommitFile(t *testing.T, ctx context.Context, f TestFile) string {
	t.Helper()
	h.CleanupObject(t, f)
	sid := h.UploadAll(t, ctx, f)
	h.FinishAndVerify(t, ctx, sid, f, 1)
	return sid
}

func (h *Harness) TruncateStaging(t *testing.T, sid string, n int64) {
	t.Helper()
	f, err := h.Staging.FS.Open(sid)
	if err != nil {
		t.Fatalf("open staging file: %v", err)
	}
	if err := f.Truncate(n); err != nil {
		t.Fatalf("truncate staging file: %v", err)
	}
	_ = f.Sync()
	_ = f.Close()
}

// BuildUploadingIncident leaves five UPLOADING sessions in five different
// durable states, as a crash could.
func (h *Harness) BuildUploadingIncident(t *testing.T, ctx context.Context) []*uploading {
	t.Helper()
	mk := func(name string) *uploading {
		return &uploading{file: NewRandomFile(t, "docs/"+name+".bin", 100_003)}
	}
	clean, tail, short, missing, fresh := mk("clean"), mk("tail"), mk("short"), mk("missing"), mk("fresh")

	// clean: file size == durable offset.
	clean.sid = h.OpenUpload(t, ctx, clean.file, 1).GetSessionId()
	h.UploadRange(t, ctx, clean.sid, clean.file, 0, 2*lcChunk)
	clean.wantOffset = 2 * lcChunk

	// short: file shorter than the durable offset -> reset to 0.
	short.sid = h.OpenUpload(t, ctx, short.file, 1).GetSessionId()
	h.UploadRange(t, ctx, short.sid, short.file, 0, 3*lcChunk)
	h.TruncateStaging(t, short.sid, 20_000)

	// missing: durable bytes claimed, file gone -> reset to 0.
	missing.sid = h.OpenUpload(t, ctx, missing.file, 1).GetSessionId()
	h.UploadRange(t, ctx, missing.sid, missing.file, 0, 3*lcChunk)
	if err := h.Staging.FS.Remove(missing.sid); err != nil {
		t.Fatalf("remove staging file: %v", err)
	}

	// fresh: opened, no bytes, no file.
	fresh.sid = h.OpenUpload(t, ctx, fresh.file, 1).GetSessionId()

	// tail: bytes on disk beyond the durable offset -> truncate.
	tail.sid = h.OpenUpload(t, ctx, tail.file, 1).GetSessionId()
	h.UploadRange(t, ctx, tail.sid, tail.file, 0, 2*lcChunk)
	h.FailNextOffsetCommit()
	if _, err := h.SendChunk(ctx, tail.sid, tail.file, 2*lcChunk, 3*lcChunk); err == nil {
		t.Fatal("chunk acknowledged although the offset commit failed")
	}
	tail.wantOffset = 2 * lcChunk

	return []*uploading{clean, tail, short, missing, fresh}
}

func (h *Harness) Snapshot(t *testing.T, ctx context.Context, sids []string, files []TestFile) stateSnapshot {
	t.Helper()
	s := stateSnapshot{Sessions: map[string]string{}, Versions: map[string]string{}, Files: map[string]string{}}
	for _, sid := range sids {
		sess := h.Session(t, sid)
		s.Sessions[sid] = fmt.Sprintf("%s offset=%d", sess.State, sess.DurableOffset)
	}
	for _, f := range files {
		v, err := h.DecoratedRepos.Versions.GetLatest(ctx, h.SourceID, f.Path)
		if errors.Is(err, repository.ErrNotFound) {
			s.Versions[f.Path] = "none"
			continue
		}
		if err != nil {
			t.Fatalf("latest version of %s: %v", f.Path, err)
		}
		c, err := h.DecoratedRepos.ContentObjects.GetBySHA256(ctx, v.ContentSHA256)
		if err != nil {
			t.Fatalf("content object for %s: %v", f.Path, err)
		}
		s.Versions[f.Path] = fmt.Sprintf("%s gen=%d sha=%x key=%s",
			v.ID, v.ObservationGeneration, v.ContentSHA256[:4], c.ObjectKey)
	}
	entries, err := h.Staging.FS.List()
	if err != nil {
		t.Fatalf("list staging: %v", err)
	}
	for _, e := range entries {
		s.Files[e.SessionID] = h.StagingDigest(t, e.SessionID)
	}
	return s
}

// CountPuts counts real S3 uploads made by the server.
func (h *Harness) CountPuts() *atomic.Int32 {
	var n atomic.Int32
	h.ObjectsDec.PutFn = func(ctx context.Context, key string, body io.Reader, size int64, hash []byte) (s3.ObjectInfo, error) {
		n.Add(1)
		return h.Objects.Put(ctx, key, body, size, hash)
	}
	return &n
}

func (h *Harness) CleanupCandidates(t *testing.T, ctx context.Context) map[string]bool {
	repo := h.DecoratedRepos.UploadSessions.UploadSessionRepository
	got, err := repo.ListStagingCleanupCandidates(ctx, time.Now().Add(time.Hour), "", 1000)
	if err != nil {
		t.Fatalf("list cleanup candidates: %v", err)
	}
	ids := map[string]bool{}
	for _, c := range got {
		ids[c.ID] = true
	}
	return ids
}

// CleanedUp: staging file gone AND the deletion recorded in the database.
func (h *Harness) CleanedUp(t *testing.T, ctx context.Context, sid string) bool {
	t.Helper()
	return h.StagingDigest(t, sid) == "absent" && !h.CleanupCandidates(t, ctx)[sid]
}

func (h *Harness) CorruptStaging(t *testing.T, sid string, f TestFile, off int64) {
	t.Helper()
	file, err := h.Staging.FS.Open(sid)
	if err != nil {
		t.Fatalf("open staging file: %v", err)
	}
	if _, err := file.WriteAt([]byte{f.Data[off] ^ 0xFF}, off); err != nil {
		t.Fatalf("corrupt staging file: %v", err)
	}
	_ = file.Sync()
	_ = file.Close()
}

// PlantCorruptKeepingMetadata overwrites f's object with same-size corrupt
// bytes whose metadata still claims the correct digest. Put uploads, then fails
// its own post-upload verification, but leaves the object in place.
func (h *Harness) PlantCorruptKeepingMetadata(t *testing.T, ctx context.Context, f TestFile) []byte {
	t.Helper()
	key := h.ObjectKey(t, f)
	bad := bytes.Clone(f.Data)
	bad[len(bad)/2] ^= 0xFF
	if _, err := h.Objects.Put(ctx, key, bytes.NewReader(bad), int64(len(bad)), f.SHA[:]); err == nil {
		t.Log("Put accepted a body that does not match its claimed SHA-256")
	}

	info, err := h.Objects.Head(ctx, key)
	if err != nil {
		t.Fatalf("planting precondition: head: %v", err)
	}
	if info.SHA256 != hex.EncodeToString(f.SHA[:]) || info.Size != int64(len(bad)) {
		t.Fatalf("planting precondition: metadata = %s/%d, want the original digest and size", info.SHA256, info.Size)
	}
	if !bytes.Equal(h.ObjectBytes(t, ctx, key), bad) {
		t.Fatal("planting precondition: stored bytes are not the corrupt bytes")
	}
	return bad
}

type testAgent struct{ id, sourceID, cred string }

func (h *Harness) newAgent(t *testing.T, name string) testAgent {
	t.Helper()
	issued, err := agent.NewAgentService(
		h.Database.Repositories().Agents,
		h.Database.Repositories().AgentConfigs,
		1*time.Hour,
	).
		Create(context.Background(), name)
	if err != nil {
		t.Fatalf("create agent %s: %v", name, err)
	}
	source := h.Database.SeedSource(t, issued.ID, 0)
	return testAgent{id: issued.ID, sourceID: source.ID, cred: issued.CredentialText}
}

func (h *Harness) ctxAs(t *testing.T, cred string) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	t.Cleanup(cancel)
	return metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+cred)
}

// countCleanupPasses counts cleanup passes (first page) and follow-up pages.
// Call it BEFORE h.startServer so the worker never reads the hook while it is
// being assigned.
func countCleanupPasses(h *Harness) (passes, pages *atomic.Int32) {
	passes, pages = new(atomic.Int32), new(atomic.Int32)
	repo := h.DecoratedRepos.UploadSessions
	real := repo.UploadSessionRepository
	repo.ListStagingCleanupCandidatesFn = func(ctx context.Context, olderThan time.Time, afterID string, limit int) ([]cleanup.StagingCleanupCandidate, error) {
		if afterID == "" {
			passes.Add(1)
		} else {
			pages.Add(1)
		}
		return real.ListStagingCleanupCandidates(ctx, olderThan, afterID, limit)
	}
	return passes, pages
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
