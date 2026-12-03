package backpressure

import (
	"errors"
	"sync"
	"testing"
)

func TestStagingQuota_ReserveAndFinish(t *testing.T) {
	q, err := NewStagingQuota(100, 20)
	if err != nil {
		t.Fatal(err)
	}

	reservation, err := q.Reserve(30)
	if err != nil {
		t.Fatal(err)
	}

	used, available := q.Snapshot()
	if used != 50 || available != 50 {
		t.Fatalf("unexpected quota: used=%d available=%d", used, available)
	}

	if err := reservation.Finish(24); err != nil {
		t.Fatal(err)
	}

	used, available = q.Snapshot()
	if used != 44 || available != 56 {
		t.Fatalf("unexpected reconciled quota: used=%d available=%d", used, available)
	}
}

func TestStagingQuota_RejectsExhaustion(t *testing.T) {
	q, err := NewStagingQuota(100, 80)
	if err != nil {
		t.Fatal(err)
	}

	_, err = q.Reserve(21)
	if !errors.Is(err, ErrStagingQuotaExceeded) {
		t.Fatalf("expected quota error, got %v", err)
	}
}

func TestStagingQuota_Release(t *testing.T) {
	q, err := NewStagingQuota(100, 80)
	if err != nil {
		t.Fatal(err)
	}

	if err := q.Release(30); err != nil {
		t.Fatal(err)
	}

	used, available := q.Snapshot()
	if used != 50 || available != 50 {
		t.Fatalf("unexpected quota: used=%d available=%d", used, available)
	}
}

func TestStagingQuota_RejectsInvalidInitialUsage(t *testing.T) {
	if _, err := NewStagingQuota(100, 101); !errors.Is(err, ErrInvalidQuota) {
		t.Fatalf("expected ErrInvalidQuota, got %v", err)
	}
}

func TestStagingQuota_RejectsNegativeReservation(t *testing.T) {
	q, _ := NewStagingQuota(100, 0)

	if _, err := q.Reserve(-1); !errors.Is(err, ErrInvalidQuota) {
		t.Fatalf("expected ErrInvalidQuota, got %v", err)
	}
}

func TestStagingQuota_FinishIsIdempotent(t *testing.T) {
	q, _ := NewStagingQuota(100, 10)

	r, err := q.Reserve(20)
	if err != nil {
		t.Fatal(err)
	}

	if err := r.Finish(15); err != nil {
		t.Fatal(err)
	}
	if err := r.Finish(15); err != nil {
		t.Fatal(err)
	}

	used, _ := q.Snapshot()
	if used != 25 {
		t.Fatalf("expected 25 used bytes, got %d", used)
	}
}

func TestStagingQuota_ConcurrentReservations(t *testing.T) {
	q, _ := NewStagingQuota(100, 0)

	const workers = 100

	var wg sync.WaitGroup
	var mu sync.Mutex
	successes := 0

	for range workers {
		wg.Add(1)

		go func() {
			defer wg.Done()

			r, err := q.Reserve(10)
			if err != nil {
				if !errors.Is(err, ErrStagingQuotaExceeded) {
					t.Errorf("unexpected error: %v", err)
				}
				return
			}

			mu.Lock()
			successes++
			mu.Unlock()

			if err := r.Finish(10); err != nil {
				t.Errorf("finish reservation: %v", err)
			}
		}()
	}

	wg.Wait()

	if successes != 10 {
		t.Fatalf("expected 10 reservations, got %d", successes)
	}

	used, available := q.Snapshot()
	if used != 100 || available != 0 {
		t.Fatalf("unexpected final quota: used=%d available=%d", used, available)
	}
}
