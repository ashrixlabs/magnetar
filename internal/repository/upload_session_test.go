package repository

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"errors"
	"fmt"
	"sync"

	// "fmt"
	// "sync"
	"testing"

	"time"

	"github.com/ashrixlabs/magnetar/internal/agent"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/ashrixlabs/magnetar/internal/ingestion"
)

type uploadTestFixture struct {
	db       *pgxpool.Pool
	uploads  *UploadSessionRepo
	agentID  string
	sourceID string
}

func newUploadTestFixture(t *testing.T) *uploadTestFixture {
	t.Helper()

	ctx := context.Background()
	db := openTestDB(t)

	repos, err := NewRepositories(db)
	if err != nil {
		t.Fatalf("create repositories: %v", err)
	}
	agentID := uuid.New().String()
	var verifier [32]byte
	if _, err := rand.Read(verifier[:]); err != nil {
		t.Fatalf("generate agent verifier: %v", err)
	}

	err = repos.Agents.Create(ctx, agent.CreateAgentParams{
		ID:                  agentID,
		Name:                "upload-integration-test",
		CredentialExpiresAt: time.Now().Add(2 * time.Hour),
	}, verifier[:])
	if err != nil {
		t.Fatalf("create test agent: %v", err)
	}

	sourceID := uuid.New().String()

	_, err = db.Exec(ctx, `
		INSERT INTO sources (
			id,
			agent_id,
			name,
			root_path_label,
			enabled,
			scan_interval_sec,
			max_file_bytes
		)
		VALUES ($1, $2, $3, $4, TRUE, 300, 10737418240)
	`,
		sourceID,
		agentID,
		"upload-test-source",
		"/data",
	)
	if err != nil {
		t.Fatalf("create test source: %v", err)
	}

	t.Cleanup(func() {
		// The database helper owns the connection pool lifecycle.
		// Test rows are isolated by their generated agent/source IDs.
	})

	return &uploadTestFixture{
		db:       db,
		uploads:  &UploadSessionRepo{db: db},
		agentID:  agentID,
		sourceID: sourceID,
	}
}

func uploadTestHash(content string) []byte {
	sum := sha256.Sum256([]byte(content))
	return sum[:]
}

func uploadTestRequest(
	agentID, sourceID string,
	generation int64,
	content string,
) ingestion.InitUploadRequest {
	return ingestion.InitUploadRequest{
		AgentID:               agentID,
		SourceID:              sourceID,
		RelativePath:          "documents/report.pdf",
		ObservationGeneration: generation,
		ExpectedSize:          int64(len(content)),
		ExpectedSHA256:        uploadTestHash(content),
		SourceMtimeNS:         100,
		SourceCtimeNS:         200,
	}
}

func TestUploadRepo_InitUpload_CreatesNewSession(t *testing.T) {
	f := newUploadTestFixture(t)
	ctx := context.Background()
	now := time.Now().UTC()

	req := uploadTestRequest(f.agentID, f.sourceID, 1, "initial file content")

	result, err := f.uploads.InitUpload(
		ctx,
		req,
		now,
		30*time.Minute,
	)
	if err != nil {
		t.Fatalf("InitUpload: %v", err)
	}

	if result.Disposition != ingestion.InitUploadNewSession {
		t.Fatalf("disposition = %v, want NEW_SESSION", result.Disposition)
	}
	if result.Session == nil {
		t.Fatal("expected upload session")
	}

	session := result.Session

	if session.ID == "" {
		t.Fatal("session ID must not be nil")
	}
	if session.AgentID != f.agentID {
		t.Fatalf("agent ID = %s, want %s", session.AgentID, f.agentID)
	}
	if session.SourceID != f.sourceID {
		t.Fatalf("source ID = %s, want %s", session.SourceID, f.sourceID)
	}
	if session.ObservationGeneration != 1 {
		t.Fatalf("generation = %d, want 1", session.ObservationGeneration)
	}
	if session.DurableOffset != 0 {
		t.Fatalf("durable offset = %d, want 0", session.DurableOffset)
	}
	if session.State != ingestion.UploadStateUploading {
		t.Fatalf("state = %s, want UPLOADING", session.State)
	}
	if session.StagingKey != "staging/"+session.ID {
		t.Fatalf("unexpected staging key: %s", session.StagingKey)
	}
	if !session.ExpiresAt.Equal(now.Add(30 * time.Minute)) {
		t.Fatalf("expiry = %v, want %v", session.ExpiresAt, now.Add(30*time.Minute))
	}
}

func TestUploadRepo_InitUpload_ExactRetryResumesSession(t *testing.T) {
	f := newUploadTestFixture(t)
	ctx := context.Background()
	now := time.Now().UTC()

	req := uploadTestRequest(f.agentID, f.sourceID, 1, "same content")

	first, err := f.uploads.InitUpload(
		ctx, req, now, 30*time.Minute,
	)
	if err != nil {
		t.Fatalf("first InitUpload: %v", err)
	}

	const durableOffset int64 = 4

	_, err = f.db.Exec(ctx, `
		UPDATE upload_sessions
		SET durable_offset = $2
		WHERE id = $1
	`, first.Session.ID, durableOffset)
	if err != nil {
		t.Fatalf("set durable offset: %v", err)
	}

	retry, err := f.uploads.InitUpload(
		ctx, req, now.Add(time.Minute), 30*time.Minute,
	)
	if err != nil {
		t.Fatalf("retry InitUpload: %v", err)
	}

	if retry.Disposition != ingestion.InitUploadResumedSession {
		t.Fatalf("disposition = %v, want RESUMED_SESSION", retry.Disposition)
	}
	if retry.Session == nil {
		t.Fatal("expected resumed session")
	}
	if retry.Session.ID != first.Session.ID {
		t.Fatalf("session ID changed: got %s, want %s",
			retry.Session.ID, first.Session.ID)
	}
	if retry.Session.DurableOffset != durableOffset {
		t.Fatalf("durable offset = %d, want %d",
			retry.Session.DurableOffset, durableOffset)
	}
}

func TestUploadRepo_InitUpload_SameGenerationDifferentMetadataConflicts(t *testing.T) {
	f := newUploadTestFixture(t)
	ctx := context.Background()
	now := time.Now().UTC()

	firstReq := uploadTestRequest(f.agentID, f.sourceID, 1, "original content")

	_, err := f.uploads.InitUpload(
		ctx, firstReq, now, 30*time.Minute,
	)
	if err != nil {
		t.Fatalf("first InitUpload: %v", err)
	}

	tests := []struct {
		name   string
		mutate func(*ingestion.InitUploadRequest)
	}{
		{
			name: "different content hash and size",
			mutate: func(req *ingestion.InitUploadRequest) {
				*req = uploadTestRequest(f.agentID, f.sourceID, 1, "modified content")
			},
		},
		{
			name: "different mtime",
			mutate: func(req *ingestion.InitUploadRequest) {
				req.SourceMtimeNS++
			},
		},
		{
			name: "different ctime",
			mutate: func(req *ingestion.InitUploadRequest) {
				req.SourceCtimeNS++
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := firstReq
			req.ExpectedSHA256 = append([]byte(nil), firstReq.ExpectedSHA256...)
			tt.mutate(&req)

			_, err := f.uploads.InitUpload(
				ctx,
				req,
				now.Add(time.Second),
				30*time.Minute,
			)

			if !errors.Is(err, ingestion.ErrUploadObservationConflict) {
				t.Fatalf("expected observation conflict, got %v", err)
			}
		})
	}
}

func TestUploadRepo_InitUpload_RejectsStaleGeneration(t *testing.T) {
	f := newUploadTestFixture(t)
	ctx := context.Background()
	now := time.Now().UTC()

	_, err := f.uploads.InitUpload(
		ctx,
		uploadTestRequest(f.agentID, f.sourceID, 5, "newer content"),
		now,
		30*time.Minute,
	)
	if err != nil {
		t.Fatalf("create generation 5: %v", err)
	}

	_, err = f.uploads.InitUpload(
		ctx,
		uploadTestRequest(f.agentID, f.sourceID, 4, "older content"),
		now.Add(time.Second),
		30*time.Minute,
	)

	if !errors.Is(err, ingestion.ErrStaleUploadObservation) {
		t.Fatalf("expected stale observation, got %v", err)
	}
}

func TestUploadRepo_InitUpload_AllowsGenerationGap(t *testing.T) {
	f := newUploadTestFixture(t)
	ctx := context.Background()
	now := time.Now().UTC()

	first, err := f.uploads.InitUpload(
		ctx,
		uploadTestRequest(f.agentID, f.sourceID, 1, "first content"),
		now,
		30*time.Minute,
	)
	if err != nil {
		t.Fatalf("generation 1: %v", err)
	}

	second, err := f.uploads.InitUpload(
		ctx,
		uploadTestRequest(f.agentID, f.sourceID, 10, "different content"),
		now.Add(time.Second),
		30*time.Minute,
	)
	if err != nil {
		t.Fatalf("generation 10: %v", err)
	}

	if second.Disposition != ingestion.InitUploadNewSession {
		t.Fatalf("disposition = %v, want NEW_SESSION", second.Disposition)
	}
	if second.Session.ID == first.Session.ID {
		t.Fatal("new content should create a new session")
	}

	var oldState string
	err = f.db.QueryRow(ctx, `
		SELECT state FROM upload_sessions WHERE id = $1
	`, first.Session.ID).Scan(&oldState)
	if err != nil {
		t.Fatalf("load old session state: %v", err)
	}

	if oldState != string(ingestion.UploadStateSuperseded) {
		t.Fatalf("old session state = %s, want SUPERSEDED", oldState)
	}
}


// Not passing
func TestUploadRepo_InitUpload_NewGenerationSameContentPreservesOffset(t *testing.T) {
	f := newUploadTestFixture(t)
	ctx := context.Background()
	now := time.Now().UTC()

	req1 := uploadTestRequest(f.agentID, f.sourceID, 1, "same file bytes")

	first, err := f.uploads.InitUpload(
		ctx,  req1, now, 30*time.Minute,
	)
	if err != nil {
		t.Fatalf("generation 1: %v", err)
	}

	const durableOffset int64 = 6

	_, err = f.db.Exec(ctx, `
		UPDATE upload_sessions
		SET durable_offset = $2
		WHERE id = $1
	`, first.Session.ID, durableOffset)
	if err != nil {
		t.Fatalf("set durable offset: %v", err)
	}

	req2 := req1
	req2.ObservationGeneration = 2
	req2.SourceMtimeNS++
	req2.SourceCtimeNS++

	second, err := f.uploads.InitUpload(
		ctx,
		req2,
		now.Add(time.Minute),
		30*time.Minute,
	)
	if err != nil {
		t.Fatalf("generation 2: %v", err)
	}

	if second.Disposition != ingestion.InitUploadResumedSession {
		t.Fatalf("disposition = %v, want RESUMED_SESSION", second.Disposition)
	}
	if second.Session.ID != first.Session.ID {
		t.Fatalf("session ID changed: got %s, want %s",
			second.Session.ID, first.Session.ID)
	}
	if second.Session.ObservationGeneration != 2 {
		t.Fatalf("generation = %d, want 2",
			second.Session.ObservationGeneration)
	}
	if second.Session.DurableOffset != durableOffset {
		t.Fatalf("offset = %d, want %d",
			second.Session.DurableOffset, durableOffset)
	}
	if second.Session.SourceMTimeNs != req2.SourceMtimeNS {
		t.Fatalf("mtime = %d, want %d",
			second.Session.SourceMTimeNs, req2.SourceMtimeNS)
	}
}

func TestUploadRepo_InitUpload_ExpiredSessionIsNotResumed(t *testing.T) {
	f := newUploadTestFixture(t)
	ctx := context.Background()
	now := time.Now().UTC()

	req := uploadTestRequest(f.agentID, f.sourceID, 1, "content")

	first, err := f.uploads.InitUpload(
		ctx, req, now, time.Minute,
	)
	if err != nil {
		t.Fatalf("first InitUpload: %v", err)
	}

	expiredAt := now.Add(2 * time.Minute)

	_, err = f.uploads.InitUpload(
		ctx, req, expiredAt, time.Minute,
	)
	if !errors.Is(err, ingestion.ErrUploadSessionExpired) {
		t.Fatalf("expected expired-session error, got %v", err)
	}

	var state string
	err = f.db.QueryRow(ctx, `
		SELECT state FROM upload_sessions WHERE id = $1
	`, first.Session.ID).Scan(&state)
	if err != nil {
		t.Fatalf("load session state: %v", err)
	}

	if state != string(ingestion.UploadStateExpired) {
		t.Fatalf("state = %s, want EXPIRED", state)
	}
}

func TestUploadRepo_InitUpload_RejectsDisabledSource(t *testing.T) {
	f := newUploadTestFixture(t)
	ctx := context.Background()

	_, err := f.db.Exec(ctx, `
		UPDATE sources SET enabled = FALSE WHERE id = $1
	`, f.sourceID)
	if err != nil {
		t.Fatalf("disable source: %v", err)
	}

	_, err = f.uploads.InitUpload(
		ctx,
		uploadTestRequest(f.agentID, f.sourceID, 1, "content"),
		time.Now().UTC(),
		30*time.Minute,
	)

	if !errors.Is(err, ingestion.ErrSourceDisabled) {
		t.Fatalf("expected source disabled, got %v", err)
	}
}

func TestUploadRepo_InitUpload_RejectsUnknownOrForeignSource(t *testing.T) {
	f := newUploadTestFixture(t)
	ctx := context.Background()

	// otherAgentID := uuid.New()
	var verifier [32]byte
	if _, err := rand.Read(verifier[:]); err != nil {
		t.Fatalf("generate verifier: %v", err)
	}

	repos, err := NewRepositories(f.db)
	if err != nil {
		t.Fatalf("error: %v",err)
	}
	err = repos.Agents.Create(ctx, agent.CreateAgentParams{
		ID:   uuid.NewString(),
		Name: "different-agent",
	}, verifier[:])
	if err != nil {
		t.Fatalf("create second agent: %v", err)
	}

	_, err = f.uploads.InitUpload(
		ctx,
		// otherAgentID,
		uploadTestRequest(uuid.NewString(), f.sourceID, 1, "content"),
		time.Now().UTC(),
		30*time.Minute,
	)

	if !errors.Is(err, ingestion.ErrSourceNotFound) {
		t.Fatalf("expected source not found, got %v", err)
	}
}

func TestUploadRepo_InitUpload_RejectsFileAboveSourceLimit(t *testing.T) {
	f := newUploadTestFixture(t)
	ctx := context.Background()

	_, err := f.db.Exec(ctx, `
		UPDATE sources SET max_file_bytes = 10 WHERE id = $1
	`, f.sourceID)
	if err != nil {
		t.Fatalf("set source size limit: %v", err)
	}

	_, err = f.uploads.InitUpload(
		ctx,
		uploadTestRequest(f.agentID,f.sourceID, 1, "this content is too large"),
		time.Now().UTC(),
		30*time.Minute,
	)

	if !errors.Is(err, ingestion.ErrSourceFileTooLarge) {
		t.Fatalf("expected file too large, got %v", err)
	}
}

func TestUploadRepo_InitUpload_ConcurrentExactRetriesCreateOneSession(t *testing.T) {
	f := newUploadTestFixture(t)
	ctx := context.Background()
	now := time.Now().UTC()

	req := uploadTestRequest(f.agentID, f.sourceID, 1, "concurrent content")

	const workers = 8

	results := make([]ingestion.InitUploadResult, workers)
	errs := make([]error, workers)

	var wg sync.WaitGroup
	wg.Add(workers)

	for i := 0; i < workers; i++ {
		go func(i int) {
			defer wg.Done()

			results[i], errs[i] = f.uploads.InitUpload(
				ctx,
				req,
				now,
				30*time.Minute,
			)
		}(i)
	}

	wg.Wait()

	var sessionID string

	for i := range results {
		if errs[i] != nil {
			t.Fatalf("worker %d: %v", i, errs[i])
		}
		if results[i].Session == nil {
			t.Fatalf("worker %d: expected session", i)
		}

		if sessionID == "" {
			sessionID = results[i].Session.ID
		} else if results[i].Session.ID != sessionID {
			t.Fatalf("worker %d returned session %s, want %s",
				i, results[i].Session.ID, sessionID)
		}
	}

	var count int
	err := f.db.QueryRow(ctx, `
		SELECT COUNT(*)
		FROM upload_sessions
		WHERE source_id = $1
		  AND relative_path = $2
		  AND state = 'UPLOADING'
	`, f.sourceID, req.RelativePath).Scan(&count)
	if err != nil {
		t.Fatalf("count active sessions: %v", err)
	}

	if count != 1 {
		t.Fatalf("active session count = %d, want 1", count)
	}
}

func TestUploadRepo_InitUpload_ConcurrentGenerationsDoNotCreateMultipleActiveSessions(t *testing.T) {
	f := newUploadTestFixture(t)
	ctx := context.Background()
	now := time.Now().UTC()

	const workers = 6

	var wg sync.WaitGroup
	errs := make([]error, workers)

	wg.Add(workers)

	for i := 0; i < workers; i++ {
		generation := int64(i + 1)

		go func(i int, generation int64) {
			defer wg.Done()

			req := uploadTestRequest(
				f.agentID,
				f.sourceID,
				generation,
				fmt.Sprintf("content-generation-%d", generation),
			)

			_, errs[i] = f.uploads.InitUpload(
				ctx,
				req,
				now,
				30*time.Minute,
			)
		}(i, generation)
	}

	wg.Wait()

	for i, err := range errs {
		if err != nil && !errors.Is(err, ingestion.ErrStaleUploadObservation) {
			t.Fatalf("worker %d: unexpected error: %v", i, err)
		}
	}

	var activeCount int
	err := f.db.QueryRow(ctx, `
		SELECT COUNT(*)
		FROM upload_sessions
		WHERE source_id = $1
		  AND relative_path = $2
		  AND state = 'UPLOADING'
	`, f.sourceID, "documents/report.pdf").Scan(&activeCount)
	if err != nil {
		t.Fatalf("count active sessions: %v", err)
	}

	if activeCount != 1 {
		t.Fatalf("active session count = %d, want 1", activeCount)
	}

	var maxGeneration int64
	err = f.db.QueryRow(ctx, `
		SELECT MAX(observation_generation)
		FROM upload_sessions
		WHERE source_id = $1
		  AND relative_path = $2
	`, f.sourceID, "documents/report.pdf").Scan(&maxGeneration)
	if err != nil {
		t.Fatalf("load max generation: %v", err)
	}

	if maxGeneration != workers {
		t.Fatalf("max generation = %d, want %d", maxGeneration, workers)
	}
}
