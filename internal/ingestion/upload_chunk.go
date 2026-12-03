package ingestion

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"sync"
	"time"

	"github.com/ashrixlabs/magnetar/internal/storage/staging"
)

type UploadChunkParams struct {
	AgentID   string
	SessionID string
	Offset    int64
	Data      []byte
}

type UploadChunkResult struct {
	// DurableOffset is the authoritative offset committed in PostgreSQL.
	DurableOffset int64

	// Duplicate indicates that this exact chunk had already been accepted.
	Duplicate bool
}

type ChunkService struct {
	repo          UploadRepository
	staging       staging.Storage
	maxChunkBytes int

	admission *UploadAdmission
	quota     *StagingQuota

	now func() time.Time
}

func NewChunkService(
	repo UploadRepository,
	admission *UploadAdmission,
	quota *StagingQuota,
	storage staging.Storage,
	maxChunkBytes int,
) (*ChunkService, error) {
	if repo == nil {
		return nil, errors.New("upload transfer repository is required")
	}
	if storage == nil {
		return nil, errors.New("staging storage is required")
	}
	if maxChunkBytes <= 0 {
		return nil, errors.New("maximum chunk size must be positive")
	}

	return &ChunkService{
		repo:          repo,
		staging:       storage,
		maxChunkBytes: maxChunkBytes,
		now:           time.Now,
		admission:     admission,
		quota:         quota,
	}, nil
}

// UploadChunk accepts one sequential chunk for an upload session.
//
// Ordering is intentional:
//
//  1. Write bytes to staging.
//  2. Sync staging.
//  3. Advance the PostgreSQL durable offset.
//  4. Return the acknowledgement.
//
// Never move the database offset before the staging data is synced.
func (s *ChunkService) UploadChunk(ctx context.Context, params UploadChunkParams) (UploadChunkResult, error) {
	if err := ctx.Err(); err != nil {
		return UploadChunkResult{}, err
	}

	if params.AgentID == "" || params.SessionID == "" {
		return UploadChunkResult{}, ErrInvalidUploadRequest
	}
	if params.Offset < 0 || len(params.Data) == 0 {
		return UploadChunkResult{}, ErrInvalidChunk
	}
	if len(params.Data) > s.maxChunkBytes {
		return UploadChunkResult{}, ErrChunkTooLarge
	}

	// Copy the payload so a caller cannot mutate the bytes while the
	// service is writing or comparing them.
	data := bytes.Clone(params.Data)

	ctx, cancel := s.admission.OperationContext(ctx)
	defer cancel()

	releaseUpload, err := s.admission.AcquireUpload(
		params.AgentID,
		params.SessionID,
	)
	if err != nil {
		return UploadChunkResult{}, err
	}
	defer releaseUpload()

	session, err := s.repo.GetForUpload(ctx, GetUploadSessionParams{
		AgentID:   params.AgentID,
		SessionID: params.SessionID,
	})
	if err != nil {
		return UploadChunkResult{}, err
	}

	if session.State != UploadStateUploading {
		return UploadChunkResult{}, ErrUploadSessionNotActive
	}

	now := s.now()
	if !session.ExpiresAt.After(now) {
		return UploadChunkResult{}, ErrUploadSessionExpired
	}

	// Use subtraction to avoid integer overflow in Offset + len(Data).
	chunkSize := int64(len(data))
	if params.Offset > session.ExpectedSize || chunkSize > session.ExpectedSize-params.Offset {
		return UploadChunkResult{}, ErrInvalidChunk
	}

	releaseStaging, err := s.admission.AcquireStaging()
	if err != nil {
		return UploadChunkResult{}, err
	}

	defer releaseStaging()

	file, err := s.openStagingFile(params.SessionID, session.DurableOffset)
	if err != nil {
		return UploadChunkResult{}, fmt.Errorf("open staging file: %w", err)
	}
	defer file.Close()

	info, err := file.Stat()
	if err != nil {
		return UploadChunkResult{}, fmt.Errorf("stat staging file: %w", err)
	}

	oldSize := info.Size()
	endOffset := params.Offset + int64(len(params.Data))

	growth := endOffset - oldSize
	growth = max(growth, 0)

	reservation, err := s.admission.ReserveStaging(s.quota, growth)
	if err != nil {
		return UploadChunkResult{}, err
	}

	// DB is authoritative. A file shorter than its committed
	// offset means acknowledged data is missing. Do not guess or silently
	// advance the offset; recovery must reconcile this condition.
	if oldSize < session.DurableOffset {
		return UploadChunkResult{}, ErrStagingRecoveryRequired
	}

	// A previous process may have written and synced bytes but crashed
	// before committing the offset. Those bytes are an uncommitted tail.
	// Remove that tail before processing another request.
	if oldSize > session.DurableOffset {

		removed := oldSize - session.DurableOffset
		if err := file.Truncate(session.DurableOffset); err != nil {
			return UploadChunkResult{}, fmt.Errorf(
				"truncate uncommitted staging tail: %w", err,
			)
		}
		if err := file.Sync(); err != nil {
			return UploadChunkResult{}, fmt.Errorf(
				"sync staging after tail truncation: %w", err,
			)
		}

		if removed > 0 {
			if err := s.quota.Release(removed); err != nil {
				return UploadChunkResult{}, err
			}
		}
	}

	endOffset = params.Offset + chunkSize

	// A retry can arrive after the server committed the chunk but before
	// the acknowledgement reached the agent.
	if params.Offset < session.DurableOffset {
		// A retry must be fully contained in the durable prefix. Partial
		// overlap is ambiguous and is rejected.
		if endOffset > session.DurableOffset {
			return UploadChunkResult{}, ErrChunkConflict
		}

		existing := make([]byte, len(data))
		n, readErr := file.ReadAt(existing, params.Offset)
		if readErr != nil && !errors.Is(readErr, io.EOF) {
			return UploadChunkResult{}, fmt.Errorf(
				"read existing staging bytes: %w", readErr,
			)
		}
		if n != len(existing) {
			return UploadChunkResult{}, ErrStagingRecoveryRequired
		}

		if !bytes.Equal(existing, data) {
			return UploadChunkResult{}, ErrChunkConflict
		}

		return UploadChunkResult{
			DurableOffset: session.DurableOffset,
			Duplicate:     true,
		}, nil
	}

	if params.Offset > session.DurableOffset {
		return UploadChunkResult{}, ErrChunkGap
	}

	// params.Offset == session.DurableOffset: this is the next new chunk.
	if err := ctx.Err(); err != nil {
		return UploadChunkResult{}, err
	}

	n, err := file.WriteAt(data, params.Offset)
	if err != nil {
		return UploadChunkResult{}, fmt.Errorf("write staging chunk: %w", err)
	}
	if n != len(data) {
		return UploadChunkResult{}, io.ErrShortWrite
	}

	if err := file.Sync(); err != nil {
		return UploadChunkResult{}, fmt.Errorf("sync staging chunk: %w", err)
	}

	// Update for real file size
	actualInfo, statErr := file.Stat()
	if statErr != nil {
		// Keep the reservation. Releasing it without knowing the
		// physical file size could undercount staging disk usage.
		return UploadChunkResult{}, statErr
	}

	actualGrowth := actualInfo.Size() - oldSize
	actualGrowth = max(actualGrowth, 0)

	if err := reservation.Finish(actualGrowth); err != nil {
		return UploadChunkResult{}, err
	}

	// If cancellation happens after Sync but before this CAS, the file
	// may contain an uncommitted tail. The next request or recovery pass
	// truncates it to the database's authoritative durable offset.
	if err := ctx.Err(); err != nil {
		return UploadChunkResult{}, err
	}

	if err := s.repo.AdvanceOffset(
		ctx,
		AdvanceUploadOffsetParams{
			AgentID:        params.AgentID,
			SessionID:      params.SessionID,
			ExpectedOffset: session.DurableOffset,
			NewOffset:      endOffset,
		},
		s.now(),
	); err != nil {
		return UploadChunkResult{}, err
	}

	return UploadChunkResult{
		DurableOffset: endOffset,
	}, nil
}

func (s *ChunkService) openStagingFile(sessionID string, durableOffset int64) (staging.File, error) {
	file, err := s.staging.Open(sessionID)
	if err == nil {
		return file, nil
	}

	if !errors.Is(err, staging.ErrStagingFileMissing) && !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}

	// IN case of any other error then fallback must be that the durable offset is 0, before creating a new
	// empty file
	if durableOffset != 0 {
		return nil, ErrStagingRecoveryRequired
	}

	file, err = s.staging.Create(sessionID)
	if err != nil {
		return nil, err
	}

	return file, nil
}

// sessionLocker serializes operations for the same session while allowing
// independent sessions to transfer concurrently.
// type sessionLocker struct {
// 	mu    sync.Mutex
// 	locks map[string]*sessionLock
// }

// type sessionLock struct {
// 	mu   sync.Mutex
// 	refs int
// }

// func newSessionLocker() sessionLocker {
// 	return sessionLocker{
// 		locks: make(map[string]*sessionLock),
// 	}
// }

// func (l *sessionLocker) Lock(key string) func() {
// 	l.mu.Lock()

// 	entry := l.locks[key]
// 	if entry == nil {
// 		entry = &sessionLock{}
// 		l.locks[key] = entry
// 	}
// 	entry.refs++

// 	l.mu.Unlock()

// 	entry.mu.Lock()

// 	return func() {
// 		entry.mu.Unlock()

// 		l.mu.Lock()
// 		entry.refs--
// 		if entry.refs == 0 {
// 			delete(l.locks, key)
// 		}
// 		l.mu.Unlock()
// 	}
// }

type sessionLocker struct {
	mu    sync.Mutex
	locks map[string]*sessionLock
}

type sessionLock struct {
	token chan struct{}
	refs  int
}

func newSessionLocker() sessionLocker {
	return sessionLocker{
		locks: make(map[string]*sessionLock),
	}
}

func (l *sessionLocker) Lock(
	ctx context.Context,
	key string,
) (func(), error) {
	l.mu.Lock()

	entry := l.locks[key]
	if entry == nil {
		entry = &sessionLock{
			token: make(chan struct{}, 1),
		}
		entry.token <- struct{}{}
		l.locks[key] = entry
	}

	entry.refs++
	l.mu.Unlock()

	select {
	case <-ctx.Done():
		l.releaseReference(key, entry)
		return nil, ctx.Err()

	case <-entry.token:
	}

	var once sync.Once

	unlock := func() {
		once.Do(func() {
			entry.token <- struct{}{}
			l.releaseReference(key, entry)
		})
	}

	return unlock, nil
}

func (l *sessionLocker) releaseReference(
	key string,
	entry *sessionLock,
) {
	l.mu.Lock()
	defer l.mu.Unlock()

	entry.refs--

	if entry.refs == 0 {
		delete(l.locks, key)
	}
}
