
package ingestion

import (
	"sync"
	"sync/atomic"
)

type UploadMetrics struct {
	activeUploads  atomic.Int64
	activeStaging  atomic.Int64

	rejections sync.Map // map[string]*atomic.Uint64
}

type UploadMetricsSnapshot struct {
	ActiveUploads int64
	ActiveStaging int64
	Rejections    map[string]uint64
}

func (m *UploadMetrics) reject(reason string) {
	value, _ := m.rejections.LoadOrStore(
		reason,
		&atomic.Uint64{},
	)

	value.(*atomic.Uint64).Add(1)
}

func (m *UploadMetrics) snapshot() UploadMetricsSnapshot {
	result := UploadMetricsSnapshot{
		ActiveUploads: m.activeUploads.Load(),
		ActiveStaging: m.activeStaging.Load(),
		Rejections:    make(map[string]uint64),
	}

	m.rejections.Range(func(key, value any) bool {
		result.Rejections[key.(string)] =
			value.(*atomic.Uint64).Load()
		return true
	})

	return result
}
