
package ingestion

import "sync"

type keyedLimiter struct {
	mu       sync.Mutex
	limit    int
	entries  map[string]int
}

func newKeyedLimiter(limit int) *keyedLimiter {
	if limit <= 0 {
		panic("keyed limiter capacity must be positive")
	}

	return &keyedLimiter{
		limit:   limit,
		entries: make(map[string]int),
	}
}

func (l *keyedLimiter) Acquire(key string) (func(), error) {
	if key == "" {
		return nil, ErrInvalidLimiterKey
	}

	l.mu.Lock()

	active := l.entries[key]
	if active >= l.limit {
		l.mu.Unlock()
		return nil, ErrUploadBackpressure
	}

	l.entries[key] = active + 1
	l.mu.Unlock()

	var once sync.Once

	return func() {
		once.Do(func() {
			l.mu.Lock()
			defer l.mu.Unlock()

			active := l.entries[key]

			if active <= 1 {
				delete(l.entries, key)
				return
			}

			l.entries[key] = active - 1
		})
	}, nil
}
