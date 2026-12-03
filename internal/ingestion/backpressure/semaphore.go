package backpressure

import "sync"

type semaphore struct {
	slots chan struct{}
}

func newSemaphore(capacity int) *semaphore {
	if capacity <= 0 {
		panic("semaphore capacity must be positive")
	}

	return &semaphore{
		slots: make(chan struct{}, capacity),
	}
}

// Acquire never waits for capacity.
func (s *semaphore) Acquire() (func(), error) {
	select {
	case s.slots <- struct{}{}:
		var once sync.Once

		return func() {
			once.Do(func() {
				<-s.slots
			})
		}, nil

	default:
		return nil, ErrUploadBackpressure
	}
}
