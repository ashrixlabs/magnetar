package backpressure

import (
	"sync"
)

type StagingQuota struct {
	mu sync.Mutex

	maxBytes  int64
	usedBytes int64
}

func NewStagingQuota(maxBytes, initialBytes int64) (*StagingQuota, error) {
	if maxBytes <= 0 || initialBytes < 0 || initialBytes > maxBytes {
		return nil, ErrInvalidQuota
	}

	return &StagingQuota{
		maxBytes:  maxBytes,
		usedBytes: initialBytes,
	}, nil
}

// Reserve reserves additional disk capacity before extending a file.
//
// The reservation remains accounted until Finish is called.
// If the actual file size cannot be determined after an I/O error,
// keeping the reservation is safer than releasing potentially occupied space.
func (q *StagingQuota) Reserve(bytes int64) (*QuotaReservation, error) {
	if bytes < 0 {
		return nil, ErrInvalidQuota
	}

	q.mu.Lock()
	defer q.mu.Unlock()

	if bytes > q.maxBytes-q.usedBytes {
		return nil, ErrStagingQuotaExceeded
	}

	q.usedBytes += bytes

	return &QuotaReservation{
		quota:    q,
		reserved: bytes,
	}, nil
}

// Release removes bytes after a successful truncation or file removal.
func (q *StagingQuota) Release(bytes int64) error {
	if bytes < 0 {
		return ErrInvalidQuota
	}

	q.mu.Lock()
	defer q.mu.Unlock()

	if bytes > q.usedBytes {
		return ErrInvalidQuota
	}

	q.usedBytes -= bytes
	return nil
}

func (q *StagingQuota) Snapshot() (used, available int64) {
	q.mu.Lock()
	defer q.mu.Unlock()

	return q.usedBytes, q.maxBytes - q.usedBytes
}

type QuotaReservation struct {
	mu sync.Mutex

	quota    *StagingQuota
	reserved int64
	finished bool
}

// Finish reconciles the reservation with the actual additional file size.
//
// actualGrowth is relative to the file size before the operation.
// It may be smaller than the reservation after a partial write.
func (r *QuotaReservation) Finish(actualGrowth int64) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	if r.finished {
		return nil
	}

	if actualGrowth < 0 {
		return ErrInvalidQuota
	}

	r.quota.mu.Lock()
	defer r.quota.mu.Unlock()

	adjustment := actualGrowth - r.reserved

	if adjustment > 0 && adjustment > r.quota.maxBytes-r.quota.usedBytes {
		// The physical write already happened. Account for it even
		// if this means the quota is exceeded, and report the violation.
		r.quota.usedBytes += adjustment
		r.finished = true
		return ErrStagingQuotaExceeded
	}

	r.quota.usedBytes += adjustment
	r.finished = true

	return nil
}
