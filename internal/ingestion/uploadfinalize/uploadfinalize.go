package uploadfinalize

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/ashrixlabs/magnetar/internal/ingestion"
	"github.com/ashrixlabs/magnetar/internal/storage/staging"
)

// UploadFinalizeService verifies complete staged files using a configurable worker pool.
//
// Jobs are owned by the UploadFinalizeService, not by the requesting RPC. Multiple
// workers may process different sessions concurrently, while duplicate
// requests for the same agent/session share one in-flight job.
type UploadFinalizeService struct {
	repo ingestion.UploadRepository

	staging staging.Storage
	jobs    chan *finalizationJob

	mu        sync.Mutex
	inFlight  map[string]*finalizationJob
	closed    bool
	closeOnce sync.Once

	workerWG sync.WaitGroup

	now func() time.Time
}

type finalizationJob struct {
	params  ingestion.FinalizeUploadParams
	done    chan struct{}
	err     error
	waiters int
}

// NewFinalizer starts workerCount workers and a bounded queue.
//
// workerCount controls how many files can be hashed concurrently.
// queueSize controls how many additional distinct jobs can wait.
//
// The maximum number of accepted distinct jobs is approximately:
// workerCount + queueSize.
func NewUploadFinalizeService(repo ingestion.UploadRepository, storage staging.Storage, workerCount, queueSize int) (*UploadFinalizeService, error) {
	if repo == nil {
		return nil, errors.New("finalization repository is required")
	}
	if storage == nil {
		return nil, errors.New("staging storage is required")
	}
	if workerCount <= 0 {
		return nil, errors.New("finalization worker count must be positive")
	}
	if queueSize <= 0 {
		return nil, errors.New("finalization queue size must be positive")
	}

	f := &UploadFinalizeService{
		repo:     repo,
		staging:  storage,
		jobs:     make(chan *finalizationJob, queueSize),
		inFlight: make(map[string]*finalizationJob),
		now:      time.Now,
	}

	for i := 0; i < workerCount; i++ {
		f.workerWG.Add(1)
		go func() {
			defer f.workerWG.Done()
			f.runWorker()
		}()
	}

	return f, nil
}

// FinalizeUpload waits for verification.
//
// Cancellation stops only this caller's wait. Once admitted, the job
// continues under the ownership of the UploadFinalizeService.
func (f *UploadFinalizeService) FinalizeUpload(ctx context.Context, params ingestion.FinalizeUploadParams) error {
	if ctx == nil {
		return errors.New("finalization context is nil")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if params.AgentID == "" || params.SessionID == "" {
		return ingestion.ErrInvalidFinalizationRequest
	}
	key := params.AgentID + ":" + params.SessionID

	f.mu.Lock()
	if f.closed {
		f.mu.Unlock()
		return ingestion.ErrFinalizerClosed
	}
	job, exists := f.inFlight[key]
	if exists {
		// Join an already accepted job. Do not consume another queue slot.
		job.waiters++
	} else {
		job = &finalizationJob{
			params: params,
			done:   make(chan struct{}),
		}

		// Never block an RPC waiting for queue capacity.
		select {
		case f.jobs <- job:
			f.inFlight[key] = job
		default:
			f.mu.Unlock()
			return ingestion.ErrFinalizationBackpressure
		}
	}
	f.mu.Unlock()

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-job.done:
		return job.err
	}
}

// Close stops admission, closes the queue, and drains accepted jobs.
//
// Workers finish their current job and then consume any remaining queued
// jobs before exiting.
func (f *UploadFinalizeService) Close() {
	f.closeOnce.Do(func() {
		f.mu.Lock()
		f.closed = true
		close(f.jobs)
		f.mu.Unlock()
	})
	f.workerWG.Wait()
}

func (f *UploadFinalizeService) runWorker() {

	for job := range f.jobs {
		err := f.process(job.params)

		key := job.params.AgentID + ":" + job.params.SessionID

		f.mu.Lock()

		job.err = err
		delete(f.inFlight, key)

		// Closing done publishes job.err to all waiters.
		close(job.done)

		f.mu.Unlock()
	}
}

// process protects the worker pool from an unexpected panic.
//
// A panic in one job must not permanently reduce worker capacity or leave
// callers blocked forever.
func (f *UploadFinalizeService) process(params ingestion.FinalizeUploadParams) (err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			err = fmt.Errorf("finalization worker panic: %v", recovered)
		}
	}()

	// The job is intentionally independent of the RPC context.
	return f.finalize(context.Background(), params)
}

func (f *UploadFinalizeService) finalize(ctx context.Context, params ingestion.FinalizeUploadParams) error {
	session, err := f.repo.GetForUpload(ctx, ingestion.GetUploadSessionParams{AgentID: params.AgentID, SessionID: params.SessionID})
	if err != nil {
		return err
	}

	switch session.State {
	case ingestion.UploadStateStaged, ingestion.UploadStateCommitted:
		return nil
	case ingestion.UploadStateUploading:
	default:
		return ingestion.ErrUploadSessionNotActive
	}
	if !session.ExpiresAt.After(f.now()) {
		return ingestion.ErrUploadSessionExpired
	}
	if session.DurableOffset != session.ExpectedSize {
		return ingestion.ErrUploadIncomplete
	}
	if session.ExpectedSize < 0 || len(session.ExpectedSHA256) != sha256.Size {
		return ingestion.ErrInvalidUploadRequest
	}

	file, err := f.staging.Open(session.ID)
	if err != nil {
		if session.ExpectedSize == 0 && errors.Is(err, staging.ErrStagingFileMissing) {
			file, err = f.staging.Create(session.ID)
			if err == nil {
				err = file.Sync()
			}
			if err != nil {
				if file != nil {
					_ = file.Close()
				}
				return fmt.Errorf("create empty staging file: %w", err)
			}
		} else if errors.Is(err, staging.ErrStagingFileMissing) {
			return ingestion.ErrStagingRecoveryRequired
		} else {
			return fmt.Errorf("open staging file for finalization: %w", err)
		}
	}
	defer file.Close()

	info, err := file.Stat()
	if err != nil {
		return fmt.Errorf("stat staging file for finalization: %w", err)
	}
	if info.Size() != session.ExpectedSize {
		return ingestion.ErrStagingRecoveryRequired
	}

	h := sha256.New()
	reader := io.NewSectionReader(file, 0, session.ExpectedSize)
	bytesHashed, err := io.Copy(h, reader)
	if err != nil {
		return fmt.Errorf("hash staged upload: %w", err)
	}
	if bytesHashed != session.ExpectedSize {
		return ingestion.ErrStagingRecoveryRequired
	}
	actual := h.Sum(nil)

	claim := ingestion.MarkUploadStagedParams{
		AgentID:        params.AgentID,
		SessionID:      params.SessionID,
		ExpectedSHA256: session.ExpectedSHA256,
	}
	if !equalDigest(actual, session.ExpectedSHA256) {
		if err := f.repo.MarkRejected(ctx, claim, f.now()); err != nil {
			return fmt.Errorf("mark integrity failure rejected: %w", err)
		}
		return ingestion.ErrUploadIntegrityMismatch
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := f.repo.MarkStaged(ctx, claim, f.now()); err != nil {
		return fmt.Errorf("mark verified upload staged: %w", err)
	}
	return nil
}

func equalDigest(a, b []byte) bool {
	if len(a) != len(b) {
		return false
	}
	var diff byte
	for i := range a {
		diff |= a[i] ^ b[i]
	}
	return diff == 0
}
