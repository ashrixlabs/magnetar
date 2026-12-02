package repository

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/ashrixlabs/magnetar/internal/ingestion"
)

func createTransferTestSession(
	t *testing.T,
	f *uploadTestFixture,
) ingestion.UploadSession {
	t.Helper()

	now := time.Now().UTC()

	result, err := f.uploads.InitUpload(
		context.Background(),
		uploadTestRequest(
			f.agentID,
			f.sourceID,
			1,
			"0123456789",
		),
		now,
		time.Hour,
	)
	if err != nil {
		t.Fatalf("InitUpload: %v", err)
	}

	if result.Session == nil {
		t.Fatal("expected upload session")
	}

	return *result.Session
}

func TestUploadSessionRepo_GetForUpload(t *testing.T) {
	f := newUploadTestFixture(t)
	session := createTransferTestSession(t, f)

	got, err := f.uploads.GetForUpload(
		context.Background(),
		ingestion.GetUploadSessionParams{
			AgentID:   f.agentID,
			SessionID: session.ID,
		},
	)
	if err != nil {
		t.Fatalf("GetForUpload: %v", err)
	}

	if got.ID != session.ID {
		t.Fatalf("session ID = %q, want %q", got.ID, session.ID)
	}

	if got.AgentID != f.agentID {
		t.Fatalf("agent ID = %q, want %q", got.AgentID, f.agentID)
	}

	if got.DurableOffset != 0 {
		t.Fatalf("durable offset = %d, want 0", got.DurableOffset)
	}

	if got.State != ingestion.UploadStateUploading {
		t.Fatalf("state = %q, want UPLOADING", got.State)
	}
}

func TestUploadSessionRepo_GetForUpload_RejectsOtherAgent(t *testing.T) {
	f := newUploadTestFixture(t)
	session := createTransferTestSession(t, f)

	_, err := f.uploads.GetForUpload(
		context.Background(),
		ingestion.GetUploadSessionParams{
			AgentID:   "00000000-0000-4000-8000-000000000001",
			SessionID: session.ID,
		},
	)

	if !errors.Is(err, ingestion.ErrUploadSessionNotFound) {
		t.Fatalf("error = %v, want ErrUploadSessionNotFound", err)
	}
}

func TestUploadSessionRepo_AdvanceOffset(t *testing.T) {
	f := newUploadTestFixture(t)
	session := createTransferTestSession(t, f)
	now := time.Now().UTC()

	err := f.uploads.AdvanceOffset(
		context.Background(),
		ingestion.AdvanceUploadOffsetParams{
			AgentID:        f.agentID,
			SessionID:      session.ID,
			ExpectedOffset: 0,
			NewOffset:      4,
		},
		now,
	)
	if err != nil {
		t.Fatalf("AdvanceOffset: %v", err)
	}

	got, err := f.uploads.GetForUpload(
		context.Background(),
		ingestion.GetUploadSessionParams{
			AgentID:   f.agentID,
			SessionID: session.ID,
		},
	)
	if err != nil {
		t.Fatalf("GetForUpload: %v", err)
	}

	if got.DurableOffset != 4 {
		t.Fatalf("durable offset = %d, want 4", got.DurableOffset)
	}
}

func TestUploadSessionRepo_AdvanceOffset_RejectsStaleCAS(t *testing.T) {
	f := newUploadTestFixture(t)
	session := createTransferTestSession(t, f)
	ctx := context.Background()
	now := time.Now().UTC()

	first := ingestion.AdvanceUploadOffsetParams{
		AgentID:        f.agentID,
		SessionID:      session.ID,
		ExpectedOffset: 0,
		NewOffset:      4,
	}

	if err := f.uploads.AdvanceOffset(ctx, first, now); err != nil {
		t.Fatalf("first AdvanceOffset: %v", err)
	}

	// The caller still believes the durable offset is zero.
	// The database must reject this stale CAS.
	err := f.uploads.AdvanceOffset(ctx, first, now)

	if !errors.Is(err, ingestion.ErrUploadOffsetConflict) {
		t.Fatalf("error = %v, want ErrUploadOffsetConflict", err)
	}

	got, err := f.uploads.GetForUpload(
		ctx,
		ingestion.GetUploadSessionParams{
			AgentID:   f.agentID,
			SessionID: session.ID,
		},
	)
	if err != nil {
		t.Fatalf("GetForUpload: %v", err)
	}

	if got.DurableOffset != 4 {
		t.Fatalf("durable offset = %d, want 4", got.DurableOffset)
	}
}

func TestUploadSessionRepo_AdvanceOffset_ConcurrentCAS(t *testing.T) {
	f := newUploadTestFixture(t)
	session := createTransferTestSession(t, f)

	const workers = 2

	var wg sync.WaitGroup
	wg.Add(workers)

	results := make(chan error, workers)

	for range workers {
		go func() {
			defer wg.Done()

			results <- f.uploads.AdvanceOffset(
				context.Background(),
				ingestion.AdvanceUploadOffsetParams{
					AgentID:        f.agentID,
					SessionID:      session.ID,
					ExpectedOffset: 0,
					NewOffset:      4,
				},
				time.Now().UTC(),
			)
		}()
	}

	wg.Wait()
	close(results)

	var successes int
	var conflicts int

	for err := range results {
		switch {
		case err == nil:
			successes++

		case errors.Is(err, ingestion.ErrUploadOffsetConflict):
			conflicts++

		default:
			t.Fatalf("unexpected concurrent CAS error: %v", err)
		}
	}

	if successes != 1 {
		t.Fatalf("successful CAS operations = %d, want 1", successes)
	}

	if conflicts != 1 {
		t.Fatalf("CAS conflicts = %d, want 1", conflicts)
	}

	got, err := f.uploads.GetForUpload(
		context.Background(),
		ingestion.GetUploadSessionParams{
			AgentID:   f.agentID,
			SessionID: session.ID,
		},
	)
	if err != nil {
		t.Fatalf("GetForUpload: %v", err)
	}

	if got.DurableOffset != 4 {
		t.Fatalf("durable offset = %d, want 4", got.DurableOffset)
	}
}

func TestUploadSessionRepo_AdvanceOffset_RejectsInvalidOffset(t *testing.T) {
	f := newUploadTestFixture(t)
	session := createTransferTestSession(t, f)

	tests := []struct {
		name string
		expected int64
		next int64
	}{
		{
			name:     "negative expected offset",
			expected: -1,
			next:     4,
		},
		{
			name:     "negative new offset",
			expected: 0,
			next:     -1,
		},
		{
			name:     "zero length advancement",
			expected: 0,
			next:     0,
		},
		{
			name:     "new offset exceeds expected size",
			expected: 0,
			next:     11,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := f.uploads.AdvanceOffset(
				context.Background(),
				ingestion.AdvanceUploadOffsetParams{
					AgentID:        f.agentID,
					SessionID:      session.ID,
					ExpectedOffset: tt.expected,
					NewOffset:      tt.next,
				},
				time.Now().UTC(),
			)

			if !errors.Is(err, ingestion.ErrInvalidUploadOffset) {
				t.Fatalf("error = %v, want ErrInvalidUploadOffset", err)
			}
		})
	}
}

func TestUploadSessionRepo_AdvanceOffset_RejectsExpiredSession(t *testing.T) {
	f := newUploadTestFixture(t)
	session := createTransferTestSession(t, f)
	ctx := context.Background()

	expiredAt := time.Now().UTC().Add(-time.Minute)

	_, err := f.db.Exec(ctx, `
		UPDATE upload_sessions
		SET expires_at = $1
		WHERE id = $2
	`, expiredAt, session.ID)
	if err != nil {
		t.Fatalf("expire test session: %v", err)
	}

	err = f.uploads.AdvanceOffset(
		ctx,
		ingestion.AdvanceUploadOffsetParams{
			AgentID:        f.agentID,
			SessionID:      session.ID,
			ExpectedOffset: 0,
			NewOffset:      4,
		},
		time.Now().UTC(),
	)

	if !errors.Is(err, ingestion.ErrUploadSessionExpired) {
		t.Fatalf("error = %v, want ErrUploadSessionExpired", err)
	}

	var state string
	err = f.db.QueryRow(ctx, `
		SELECT state
		FROM upload_sessions
		WHERE id = $1
	`, session.ID).Scan(&state)
	if err != nil {
		t.Fatalf("load session state: %v", err)
	}

	if state != string(ingestion.UploadStateExpired) {
		t.Fatalf("state = %q, want EXPIRED", state)
	}
}

func TestUploadSessionRepo_AdvanceOffset_RejectsNonUploadingSession(t *testing.T) {
	f := newUploadTestFixture(t)
	session := createTransferTestSession(t, f)
	ctx := context.Background()

	_, err := f.db.Exec(ctx, `
		UPDATE upload_sessions
		SET state = 'STAGED'
		WHERE id = $1
	`, session.ID)
	if err != nil {
		t.Fatalf("stage test session: %v", err)
	}

	err = f.uploads.AdvanceOffset(
		ctx,
		ingestion.AdvanceUploadOffsetParams{
			AgentID:        f.agentID,
			SessionID:      session.ID,
			ExpectedOffset: 0,
			NewOffset:      4,
		},
		time.Now().UTC(),
	)

	if !errors.Is(err, ingestion.ErrUploadSessionNotActive) {
		t.Fatalf("error = %v, want ErrUploadSessionNotActive", err)
	}
}