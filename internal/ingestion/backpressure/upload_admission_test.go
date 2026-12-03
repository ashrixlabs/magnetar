package backpressure

import (
	"context"
	"errors"
	"testing"
	"time"
)

func newTestAdmission(t *testing.T) *UploadAdmission {
	t.Helper()

	a, err := NewUploadAdmission(UploadAdmissionConfig{
		MaxConcurrentUploads:  2,
		MaxConcurrentPerAgent: 1,
		MaxConcurrentStaging:  1,
		OperationTimeout:      30 * time.Second,
	}, nil)
	if err != nil {
		t.Fatal(err)
	}

	return a
}

func TestUploadAdmission_GlobalLimit(t *testing.T) {
	a := newTestAdmission(t)

	r1, err := a.AcquireUpload("agent-a", "session-a")
	if err != nil {
		t.Fatal(err)
	}
	defer r1()

	r2, err := a.AcquireUpload("agent-b", "session-b")
	if err != nil {
		t.Fatal(err)
	}
	defer r2()

	_, err = a.AcquireUpload("agent-c", "session-c")
	if !errors.Is(err, ErrUploadBackpressure) {
		t.Fatalf("expected global backpressure, got %v", err)
	}

	if got := a.Metrics().Rejections["global"]; got != 1 {
		t.Fatalf("expected one global rejection, got %d", got)
	}
}

func TestUploadAdmission_PerAgentLimit(t *testing.T) {
	a := newTestAdmission(t)

	release, err := a.AcquireUpload("agent-a", "session-a")
	if err != nil {
		t.Fatal(err)
	}
	defer release()

	_, err = a.AcquireUpload("agent-a", "session-b")
	if !errors.Is(err, ErrUploadBackpressure) {
		t.Fatalf("expected per-agent backpressure, got %v", err)
	}

	if got := a.Metrics().Rejections["agent"]; got != 1 {
		t.Fatalf("expected one agent rejection, got %d", got)
	}
}

func TestUploadAdmission_SessionContention(t *testing.T) {
	a := newTestAdmission(t)

	release, err := a.AcquireUpload("agent-a", "session-a")
	if err != nil {
		t.Fatal(err)
	}
	defer release()

	_, err = a.AcquireUpload("agent-b", "session-a")
	if !errors.Is(err, ErrUploadSessionBusy) {
		t.Fatalf("expected session busy, got %v", err)
	}

	if got := a.Metrics().Rejections["session"]; got != 1 {
		t.Fatalf("expected one session rejection, got %d", got)
	}
}

func TestUploadAdmission_IndependentSessions(t *testing.T) {
	a := newTestAdmission(t)

	r1, err := a.AcquireUpload("agent-a", "session-a")
	if err != nil {
		t.Fatal(err)
	}
	defer r1()

	// Per-agent limit is one, so another session for this agent
	// is intentionally rejected.
	_, err = a.AcquireUpload("agent-a", "session-b")
	if !errors.Is(err, ErrUploadBackpressure) {
		t.Fatalf("expected per-agent rejection, got %v", err)
	}

	// A different agent can upload concurrently.
	r2, err := a.AcquireUpload("agent-b", "session-b")
	if err != nil {
		t.Fatalf("independent agent should be admitted: %v", err)
	}
	r2()
}

func TestUploadAdmission_StagingLimit(t *testing.T) {
	a := newTestAdmission(t)

	release, err := a.AcquireStaging()
	if err != nil {
		t.Fatal(err)
	}
	defer release()

	_, err = a.AcquireStaging()
	if !errors.Is(err, ErrUploadBackpressure) {
		t.Fatalf("expected staging backpressure, got %v", err)
	}

	if got := a.Metrics().Rejections["staging_io"]; got != 1 {
		t.Fatalf("expected one staging rejection, got %d", got)
	}
}

func TestUploadAdmission_ReleaseAllCapacity(t *testing.T) {
	a := newTestAdmission(t)

	release, err := a.AcquireUpload("agent-a", "session-a")
	if err != nil {
		t.Fatal(err)
	}

	release()

	release2, err := a.AcquireUpload("agent-a", "session-a")
	if err != nil {
		t.Fatalf("capacity should be released: %v", err)
	}
	release2()

	snapshot := a.Metrics()
	if snapshot.ActiveUploads != 0 {
		t.Fatalf("expected zero active uploads, got %d", snapshot.ActiveUploads)
	}
}

func TestUploadAdmission_OperationContext(t *testing.T) {
	a := newTestAdmission(t)

	ctx, cancel := a.OperationContext(context.Background())
	defer cancel()

	select {
	case <-ctx.Done():
		t.Fatal("operation context expired immediately")
	default:
	}

	cancel()

	select {
	case <-ctx.Done():
	case <-time.After(time.Second):
		t.Fatal("operation context was not cancelled")
	}
}

func TestUploadAdmission_StagingQuotaRejection(t *testing.T) {
	a := newTestAdmission(t)

	quota, err := NewStagingQuota(100, 90)
	if err != nil {
		t.Fatal(err)
	}

	_, err = a.ReserveStaging(quota, 20)
	if !errors.Is(err, ErrStagingQuotaExceeded) {
		t.Fatalf("expected quota rejection, got %v", err)
	}

	if got := a.Metrics().Rejections["staging_quota"]; got != 1 {
		t.Fatalf("expected one quota rejection, got %d", got)
	}
}
