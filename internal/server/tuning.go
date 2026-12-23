package server

import "time"

// Tuning holds background-worker settings.
// Zero fields fall back to DefaultTuning.
type Tuning struct {
	CleanupStagingGrace    time.Duration
	CleanupBatchSize       int
	ReconcileBatchSize     int
	ReconcileOrphanGrace   time.Duration
	ReconcileVerifyContent bool
}

func DefaultTuning() Tuning {
	return Tuning{
		CleanupStagingGrace:  30 * time.Minute,
		CleanupBatchSize:     30,
		ReconcileBatchSize:   30,
		ReconcileOrphanGrace: 30 * time.Minute,
	}
}

func (t Tuning) withDefaults() Tuning {
	d := DefaultTuning()
	if t.CleanupStagingGrace == 0 {
		t.CleanupStagingGrace = d.CleanupStagingGrace
	}
	if t.CleanupBatchSize == 0 {
		t.CleanupBatchSize = d.CleanupBatchSize
	}
	if t.ReconcileBatchSize == 0 {
		t.ReconcileBatchSize = d.ReconcileBatchSize
	}
	if t.ReconcileOrphanGrace == 0 {
		t.ReconcileOrphanGrace = d.ReconcileOrphanGrace
	}
	return t
}
