package backpressure

import (
	"context"
	"errors"
	"sync"
	"time"
)

type UploadAdmissionConfig struct {
	MaxConcurrentUploads  int
	MaxConcurrentPerAgent int
	MaxConcurrentStaging  int
	OperationTimeout      time.Duration
}

type UploadAdmission struct {
	global   *semaphore
	agents   *keyedLimiter
	sessions *keyedLimiter
	staging  *semaphore

	timeout time.Duration
	metrics *UploadMetrics
}

func NewUploadAdmission(cfg UploadAdmissionConfig, metrics *UploadMetrics) (*UploadAdmission, error) {
	if cfg.MaxConcurrentUploads <= 0 || cfg.MaxConcurrentPerAgent <= 0 ||
		cfg.MaxConcurrentStaging <= 0 || cfg.OperationTimeout <= 0 {
		return nil, ErrInvalidAdmissionConfig
	}

	if metrics == nil {
		metrics = &UploadMetrics{}
	}

	return &UploadAdmission{
		global:   newSemaphore(cfg.MaxConcurrentUploads),
		agents:   newKeyedLimiter(cfg.MaxConcurrentPerAgent),
		sessions: newKeyedLimiter(1),
		staging:  newSemaphore(cfg.MaxConcurrentStaging),
		timeout:  cfg.OperationTimeout,
		metrics:  metrics,
	}, nil
}

// AcquireUpload performs immediate admission for one upload request.
// All acquired slots are released through the returned function.
func (a *UploadAdmission) AcquireUpload(
	agentID string,
	sessionID string,
) (func(), error) {
	releaseGlobal, err := a.global.Acquire()
	if err != nil {
		a.metrics.reject("global")
		return nil, err
	}

	releaseAgent, err := a.agents.Acquire(agentID)
	if err != nil {
		releaseGlobal()
		a.metrics.reject("agent")
		return nil, err
	}

	releaseSession, err := a.sessions.Acquire(sessionID)
	if err != nil {
		releaseAgent()
		releaseGlobal()
		a.metrics.reject("session")
		return nil, ErrUploadSessionBusy
	}

	a.metrics.activeUploads.Add(1)

	var once sync.Once

	return func() {
		once.Do(func() {
			releaseSession()
			releaseAgent()
			releaseGlobal()
			a.metrics.activeUploads.Add(-1)
		})
	}, nil
}

// AcquireStaging limits simultaneous staging filesystem operations.
func (a *UploadAdmission) AcquireStaging() (func(), error) {
	release, err := a.staging.Acquire()
	if err != nil {
		a.metrics.reject("staging_io")
		return nil, err
	}

	a.metrics.activeStaging.Add(1)
	var once sync.Once

	return func() {
		once.Do(func() {
			release()
			a.metrics.activeStaging.Add(-1)
		})
	}, nil
}

func (a *UploadAdmission) ReserveStaging(quota *StagingQuota, bytes int64) (*QuotaReservation, error) {
	reservation, err := quota.Reserve(bytes)
	if errors.Is(err, ErrStagingQuotaExceeded) {
		a.metrics.reject("staging_quota")
	}
	return reservation, err
}

// OperationContext bounds the duration of application work.
func (a *UploadAdmission) OperationContext(parent context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(parent, a.timeout)
}

func (a *UploadAdmission) Metrics() UploadMetricsSnapshot {
	return a.metrics.snapshot()
}
