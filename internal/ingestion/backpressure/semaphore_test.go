package backpressure

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"
)

func TestSemaphore_AcquireWithinCapacity(t *testing.T) {
	s := newSemaphore(2)

	release1, err := s.Acquire()
	if err != nil {
		t.Fatalf("first acquire: %v", err)
	}

	release2, err := s.Acquire()
	if err != nil {
		t.Fatalf("second acquire: %v", err)
	}

	release1()
	release2()
}

func TestSemaphore_RejectsWhenFull(t *testing.T) {
	s := newSemaphore(1)

	release, err := s.Acquire()
	if err != nil {
		t.Fatal(err)
	}
	defer release()

	_, err = s.Acquire()
	if !errors.Is(err, ErrUploadBackpressure) {
		t.Fatalf("expected ErrUploadBackpressure, got %v", err)
	}
}

func TestSemaphore_ReleasesCapacity(t *testing.T) {
	s := newSemaphore(1)

	release, err := s.Acquire()
	if err != nil {
		t.Fatal(err)
	}

	release()

	release2, err := s.Acquire()
	if err != nil {
		t.Fatalf("expected available capacity: %v", err)
	}
	release2()
}

func TestSemaphore_ReleaseIsIdempotent(t *testing.T) {
	s := newSemaphore(2)

	rel1, err := s.Acquire()
	if err != nil {
		t.Fatalf("first acquire failed: %v", err)
	}

	rel2, err := s.Acquire()
	if err != nil {
		t.Fatalf("second acquire failed: %v", err)
	}

	// Releasing rel1 multiple times should only free a single slot
	rel1()
	rel1()
	rel1()

	rel3, err := s.Acquire()
	if err != nil {
		t.Fatalf("expected one available slot after releasing rel1 got: %v", err)
	}

	// Capacity 2 should now be full again rel2 and rel3 are active

	rel4, err := s.Acquire()
	if !errors.Is(err, ErrUploadBackpressure) {
		t.Fatalf("expect ErrUploadBackpressure when capacity is full, got : %v", err)
	}

	if rel4 != nil {
		t.Fatal("expected nil release func on backpressure")
	}

	rel2()
	rel3()
}

func TestSemaphore_ConcurrentCapacityNeverExceeded(t *testing.T) {
	const (
		capacity = 4
		workers  = 100
	)

	s := newSemaphore(capacity)

	var active atomic.Int64
	var maximum atomic.Int64

	var wg sync.WaitGroup

	for range workers {
		wg.Add(1)

		go func() {
			defer wg.Done()

			release, err := s.Acquire()
			if err != nil {
				if !errors.Is(err, ErrUploadBackpressure) {
					t.Errorf("unexpected error: %v", err)
				}
				return
			}
			defer release()

			current := active.Add(1)
			defer active.Add(-1)

			for {
				old := maximum.Load()
				if current <= old || maximum.CompareAndSwap(old, current) {
					break
				}
			}
		}()
	}

	wg.Wait()

	if got := maximum.Load(); got > capacity {
		t.Fatalf("capacity exceeded: got %d, limit %d", got, capacity)
	}

	if got := active.Load(); got != 0 {
		t.Fatalf("active operations remaining: %d", got)
	}
}

func TestSemaphore_ConcurrentRelease(t *testing.T) {
	s := newSemaphore(1)

	release, err := s.Acquire()
	if err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup

	for range 20 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			release()
		}()
	}

	wg.Wait()

	release2, err := s.Acquire()
	if err != nil {
		t.Fatalf("capacity not released: %v", err)
	}
	release2()
}
