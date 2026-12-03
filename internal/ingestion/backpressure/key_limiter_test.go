package backpressure

import (
	"errors"
	"sync"
	"testing"
)

func TestKeyedLimiter_EnforcesPerKeyLimit(t *testing.T) {
	l := newKeyedLimiter(2)

	release1, err := l.Acquire("agent-a")
	if err != nil {
		t.Fatal(err)
	}
	defer release1()

	release2, err := l.Acquire("agent-a")
	if err != nil {
		t.Fatal(err)
	}
	defer release2()

	if _, err := l.Acquire("agent-a"); !errors.Is(err, ErrUploadBackpressure) {
		t.Fatalf("expected backpressure, got %v", err)
	}

	// Another agent has independent capacity.
	release3, err := l.Acquire("agent-b")
	if err != nil {
		t.Fatalf("agent-b should have capacity: %v", err)
	}
	release3()
}

func TestKeyedLimiter_RemovesInactiveEntries(t *testing.T) {
	l := newKeyedLimiter(1)

	release, err := l.Acquire("agent-a")
	if err != nil {
		t.Fatal(err)
	}

	release()

	l.mu.Lock()
	defer l.mu.Unlock()

	if _, exists := l.entries["agent-a"]; exists {
		t.Fatal("inactive key was not removed")
	}
}

func TestKeyedLimiter_RejectsEmptyKey(t *testing.T) {
	l := newKeyedLimiter(1)

	_, err := l.Acquire("")
	if !errors.Is(err, ErrInvalidLimiterKey) {
		t.Fatalf("expected ErrInvalidLimiterKey, got %v", err)
	}
}

func TestKeyedLimiter_ConcurrentSameKey(t *testing.T) {
	const workers = 100

	l := newKeyedLimiter(1)

	var wg sync.WaitGroup
	var mu sync.Mutex
	successes := 0

	start := make(chan struct{})

	for range workers {
		wg.Add(1)

		go func() {
			defer wg.Done()
			<-start

			release, err := l.Acquire("same-agent")
			if err != nil {
				if !errors.Is(err, ErrUploadBackpressure) {
					t.Errorf("unexpected error: %v", err)
				}
				return
			}

			mu.Lock()
			successes++
			mu.Unlock()

			release()
		}()
	}

	close(start)
	wg.Wait()

	if successes == 0 {
		t.Fatal("expected at least one successful acquisition")
	}

	l.mu.Lock()
	defer l.mu.Unlock()

	if len(l.entries) != 0 {
		t.Fatalf("expected empty entries map, got %d entries", len(l.entries))
	}
}
