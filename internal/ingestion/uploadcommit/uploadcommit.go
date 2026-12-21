package uploadcommit

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"runtime/debug"
	"sync"
	"time"

	"github.com/ashrixlabs/magnetar/internal/ingestion"
	"github.com/ashrixlabs/magnetar/internal/storage/s3"
	"github.com/ashrixlabs/magnetar/internal/storage/staging"
)

type CommitObserver interface {
	CommitFinished(result, code string, took time.Duration)
}

type SchedulerConfig struct {
	BatchSize     int
	ScanInterval  time.Duration
	RetryInterval time.Duration

	// Zero values use defaults (5s and 1h).
	FailureBackoffBase time.Duration
	FailureBackoffMax  time.Duration

	// Nil discards logs.
	Logger *slog.Logger

	Observer CommitObserver
}

type ObjectStore interface {
	Verify(ctx context.Context, objectKey string, expectedSHA256 []byte, expectedSize int64) (exists bool, err error)
	Put(ctx context.Context, objectKey string, reader io.Reader, size int64, sha256 []byte) (s3.ObjectInfo, error)
}

type stagedUploadRepository interface {
	ListStaged(ctx context.Context, now time.Time, limit int) ([]ingestion.UploadSession, error)
	RecordPromotionFailure(ctx context.Context, params ingestion.RecordPromotionFailureParams, now time.Time) error
}

type CommitJob struct {
	upload ingestion.UploadSession
	done   chan struct{}
	err    error
}

type UploadCommitService struct {
	versionRepo       ingestion.IngestedVersionRepository
	uploadSessionRepo stagedUploadRepository

	stagingStorage staging.Storage
	objectStore    ObjectStore

	config SchedulerConfig

	jobs chan *CommitJob

	ctx    context.Context
	cancel context.CancelFunc

	mu       sync.Mutex
	inFlight map[string]*CommitJob
	closed   bool

	workers sync.WaitGroup
	close   sync.Once

	observer CommitObserver

	logger             *slog.Logger
	now                func() time.Time
	scanBackoffInitial time.Duration
	scanBackoffMax     time.Duration
}

func NewUploadCommitService(
	ctx context.Context,
	repo ingestion.IngestedVersionRepository,
	uploadRepo stagedUploadRepository,
	staging staging.Storage,
	objects ObjectStore,
	workerCount int,
	queueSize int,
	config SchedulerConfig,
) (*UploadCommitService, error) {
	if ctx == nil {
		return nil, errors.New("promotion parent context is nil")
	}
	if repo == nil {
		return nil, errors.New("promotion repository is nil")
	}
	if uploadRepo == nil {
		return nil, errors.New("promotion upload repository is nil")
	}
	if staging == nil {
		return nil, errors.New("promotion staging storage is nil")
	}
	if objects == nil {
		return nil, errors.New("promotion object store is nil")
	}
	if workerCount <= 0 {
		return nil, errors.New("promotion worker count must be positive")
	}
	if queueSize <= 0 {
		return nil, errors.New("promotion queue size must be positive")
	}

	if config.BatchSize <= 0 {
		return nil, errors.New("promotion batch size must be positive")
	}
	if config.ScanInterval <= 0 {
		return nil, errors.New("promotion scan interval must be positive")
	}
	if config.RetryInterval <= 0 {
		return nil, errors.New("promotion retry interval must be positive")
	}

	if config.FailureBackoffBase <= 0 {
		config.FailureBackoffBase = defaultFailureBackoffBase
	}
	if config.FailureBackoffMax <= 0 {
		config.FailureBackoffMax = defaultFailureBackoffMax
	}
	if config.FailureBackoffMax < config.FailureBackoffBase {
		return nil, errors.New("promotion failure backoff max is below base")
	}
	logger := config.Logger
	if logger == nil {
		logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}

	ctx, cancel := context.WithCancel(ctx)

	s := &UploadCommitService{
		versionRepo:        repo,
		uploadSessionRepo:  uploadRepo,
		stagingStorage:     staging,
		objectStore:        objects,
		jobs:               make(chan *CommitJob, queueSize),
		ctx:                ctx,
		cancel:             cancel,
		inFlight:           make(map[string]*CommitJob),
		config:             config,
		observer:           config.Observer,
		logger:             logger,
		now:                func() time.Time { return time.Now().UTC() },
		scanBackoffInitial: defaultScanBackoffInitial,
		scanBackoffMax:     defaultScanBackoffMax,
	}

	for i := 0; i < workerCount; i++ {
		s.workers.Add(1)
		go func() {
			defer s.workers.Done()
			s.runWorker()
		}()
	}

	return s, nil
}

// This is async, it doesn't wait for the job to be done
func (s *UploadCommitService) submit(upload ingestion.UploadSession) (*CommitJob, error) {
	if upload.ID == "" {
		return nil, errors.New("promotion session ID is empty")
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return nil, ingestion.ErrPromotionClosed
	}

	if job, exists := s.inFlight[upload.ID]; exists {
		return job, nil
	}

	job := &CommitJob{
		upload: upload,
		done:   make(chan struct{}),
	}

	select {
	case s.jobs <- job:
		s.inFlight[upload.ID] = job
		return job, nil

	default:
		return nil, ingestion.ErrPromotionQueueFull
	}
}

// This is synchronous, it waits for the job to be done
func (s *UploadCommitService) Commit(ctx context.Context, upload ingestion.UploadSession) error {
	if ctx == nil {
		return errors.New("promotion request context is nil")
	}

	job, err := s.submit(upload)
	if err != nil {
		return err
	}

	select {
	case <-job.done:
		return job.err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *UploadCommitService) runWorker() {
	for job := range s.jobs {
		start := time.Now()
		err := s.promoteWithRecover(job.upload)
		s.observePromotion(err, time.Since(start))
		if err != nil {
			// Record BEFORE leaving inFlight so a scan cannot resubmit the
			// session before its next_retry_at is stored.
			s.recordFailure(job.upload, err)
		}

		s.mu.Lock()
		job.err = err
		delete(s.inFlight, job.upload.ID)
		close(job.done)
		s.mu.Unlock()
	}
}

func (s *UploadCommitService) observePromotion(err error, took time.Duration) {
	if s.observer == nil {
		return
	}
	switch {
	case err == nil:
		s.observer.CommitFinished("success", "", took)
	case s.ctx.Err() != nil: // shutdown interrupted it: not the upload's fault
		s.observer.CommitFinished("cancelled", "", took)
	default:
		code, permanent := classify(err)
		result := "retry"
		if permanent {
			result = "rejected"
		}
		s.observer.CommitFinished(result, code, took)
	}
}

// promoteWithRecover runs promote and converts a panic into a transient error, so a
// bug in one session cannot crash the process or kill a worker goroutine.
func (s *UploadCommitService) promoteWithRecover(upload ingestion.UploadSession) (err error) {
	defer func() {
		if r := recover(); r != nil {
			s.logger.Error("promotion panicked",
				"session_id", upload.ID,
				"panic", fmt.Sprint(r),
				"stack", string(debug.Stack()),
			)
			err = &promotionError{
				code: CodePromotionPanic,
				err:  fmt.Errorf("promotion panicked: %v", r),
			}
		}
	}()
	return s.promote(s.ctx, upload)
}

func (s *UploadCommitService) Close() {
	s.close.Do(func() {
		s.mu.Lock()
		s.closed = true
		s.cancel()
		close(s.jobs)
		s.mu.Unlock()

		s.workers.Wait()
	})
}

func (s *UploadCommitService) promote(ctx context.Context, upload ingestion.UploadSession) error {
	if len(upload.ExpectedSHA256) != sha256.Size {
		return fmt.Errorf("session %s has invalid expected SHA-256 length", upload.ID)
	}

	file, err := s.stagingStorage.Open(upload.ID)
	if err != nil {
		if isStagingMissing(err) {
			return permanentError(CodeStagingMissing, fmt.Errorf("open staging file: %w", err))
		}
		return fmt.Errorf("open staging file: %w", err)
	}
	defer func() {
		_ = file.Close()
	}()

	info, err := file.Stat()
	if err != nil {
		return fmt.Errorf("stat staging file: %w", err)
	}

	if info.Size() != upload.ExpectedSize {
		return permanentError(CodeStagingSizeMismatch, fmt.Errorf("staging size mismatch: expected %d, got %d", upload.ExpectedSize, info.Size()))
	}

	reader := io.NewSectionReader(file, 0, upload.ExpectedSize)

	hash := sha256.New()

	if _, err := io.Copy(hash, reader); err != nil {
		return fmt.Errorf("hash staging file: %w", err)
	}

	actualHash := hash.Sum(nil)

	if !equalBytes(actualHash, upload.ExpectedSHA256) {
		return permanentError(CodeStagingHashMismatch, fmt.Errorf("staging SHA-256 mismatch for session %s", upload.ID))
	}

	objectKey, err := s3.ObjectKey(actualHash)
	if err != nil {
		return fmt.Errorf("build object key: %w", err)
	}

	exists, err := s.objectStore.Verify(ctx, objectKey, upload.ExpectedSHA256, upload.ExpectedSize)
	if err != nil {
		return fmt.Errorf("verify existing object: %w", err)
	}

	if !exists {
		if err := ctx.Err(); err != nil {
			return err
		}

		// Read from the same open descriptor used for hashing.
		reader := io.NewSectionReader(file, 0, upload.ExpectedSize)

		if _, err := s.objectStore.Put(
			ctx,
			objectKey,
			reader,
			upload.ExpectedSize,
			upload.ExpectedSHA256,
		); err != nil {
			return fmt.Errorf("upload content object: %w", err)
		}
	}

	if err := ctx.Err(); err != nil {
		return err
	}

	return s.versionRepo.Commit(ctx, ingestion.CommitVersionParams{
		SessionID:             upload.ID,
		AgentID:               upload.AgentID,
		SourceID:              upload.SourceID,
		RelativePath:          upload.RelativePath,
		ObservationGeneration: upload.ObservationGeneration,
		SizeBytes:             upload.ExpectedSize,
		ContentSHA256:         actualHash,
		ObjectKey:             objectKey,
		SourceMtimeNS:         upload.SourceMTimeNs,
		SourceCtimeNS:         upload.SourceCTimeNs,
		Now:                   time.Now().UTC(),
	})
}

func equalBytes(a, b []byte) bool {
	if len(a) != len(b) {
		return false
	}

	var diff byte
	for i := range a {
		diff |= a[i] ^ b[i]
	}

	return diff == 0
}
