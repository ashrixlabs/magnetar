package uploadchunk

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/ashrixlabs/magnetar/internal/ingestion"
	"github.com/ashrixlabs/magnetar/internal/ingestion/backpressure"
	"github.com/ashrixlabs/magnetar/internal/storage/staging"
)

type UploadChunkService struct {
	repo          ingestion.UploadRepository
	staging       staging.Storage
	maxChunkBytes int
	admission     *backpressure.UploadAdmission
	quota         *backpressure.StagingQuota
	now           func() time.Time
}

func NewUploadChunkService(
	repo ingestion.UploadRepository,
	admission *backpressure.UploadAdmission,
	quota *backpressure.StagingQuota,
	storage staging.Storage,
	maxChunkBytes int,
) (*UploadChunkService, error) {
	if repo == nil {
		return nil, errors.New("upload chunk repository is required")
	}
	if admission == nil {
		return nil, errors.New("upload chunk admission is required")
	}
	if quota == nil {
		return nil, errors.New("upload chunk staging quota is required")
	}
	if storage == nil {
		return nil, errors.New("upload chunk staging storage is required")
	}
	if maxChunkBytes <= 0 {
		return nil, errors.New("maximum chunk size must be positive")
	}

	return &UploadChunkService{
		repo:          repo,
		staging:       storage,
		maxChunkBytes: maxChunkBytes,
		admission:     admission,
		quota:         quota,
		now:           time.Now,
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
func (s *UploadChunkService) UploadChunk(ctx context.Context, params ingestion.UploadChunkParams) (ingestion.UploadChunkResult, error) {
	if ctx == nil {
		return ingestion.UploadChunkResult{}, errors.New("upload chunk context is nil")
	}
	if err := ctx.Err(); err != nil {
		return ingestion.UploadChunkResult{}, err
	}

	if params.AgentID == "" || params.SessionID == "" {
		return ingestion.UploadChunkResult{}, ingestion.ErrInvalidUploadRequest
	}
	if params.Offset < 0 || len(params.Data) == 0 {
		return ingestion.UploadChunkResult{}, ingestion.ErrInvalidChunk
	}
	if len(params.Data) > s.maxChunkBytes {
		return ingestion.UploadChunkResult{}, ingestion.ErrChunkTooLarge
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
		return ingestion.UploadChunkResult{}, err
	}
	defer releaseUpload()

	session, err := s.repo.GetForUpload(ctx, ingestion.GetUploadSessionParams{
		AgentID:   params.AgentID,
		SessionID: params.SessionID,
	})
	if err != nil {
		return ingestion.UploadChunkResult{}, err
	}

	if session.State != ingestion.UploadStateUploading {
		return ingestion.UploadChunkResult{}, ingestion.ErrUploadSessionNotActive
	}

	now := s.now()
	if !session.ExpiresAt.After(now) {
		return ingestion.UploadChunkResult{}, ingestion.ErrUploadSessionExpired
	}

	// Use subtraction to avoid integer overflow in Offset + len(Data).
	chunkSize := int64(len(data))
	if params.Offset > session.ExpectedSize || chunkSize > session.ExpectedSize-params.Offset {
		return ingestion.UploadChunkResult{}, ingestion.ErrInvalidChunk
	}

	releaseStaging, err := s.admission.AcquireStaging()
	if err != nil {
		return ingestion.UploadChunkResult{}, err
	}

	defer releaseStaging()

	file, err := s.openStagingFile(params.SessionID, session.DurableOffset)
	if err != nil {
		return ingestion.UploadChunkResult{}, fmt.Errorf("open staging file: %w", err)
	}
	defer file.Close()

	info, err := file.Stat()
	if err != nil {
		return ingestion.UploadChunkResult{}, fmt.Errorf("stat staging file: %w", err)
	}

	oldSize := info.Size()

	// DB is authoritative. A file shorter than its committed
	// offset means acknowledged data is missing. Do not guess or silently
	// advance the offset; recovery must reconcile this condition.
	if oldSize < session.DurableOffset {
		return ingestion.UploadChunkResult{}, ingestion.ErrStagingRecoveryRequired
	}

	endOffset := params.Offset + int64(len(params.Data))

	growth := endOffset - oldSize
	growth = max(growth, 0)

	// A previous process may have written and synced bytes but crashed
	// before committing the offset. Those bytes are an uncommitted tail.
	// Remove that tail before processing another request.
	if oldSize > session.DurableOffset {

		removed := oldSize - session.DurableOffset
		if err := file.Truncate(session.DurableOffset); err != nil {
			return ingestion.UploadChunkResult{}, fmt.Errorf(
				"truncate uncommitted staging tail: %w", err,
			)
		}
		if err := file.Sync(); err != nil {
			return ingestion.UploadChunkResult{}, fmt.Errorf(
				"sync staging after tail truncation: %w", err,
			)
		}

		if removed > 0 {
			if err := s.quota.Release(removed); err != nil {
				return ingestion.UploadChunkResult{}, err
			}
		}
		oldSize = session.DurableOffset
	}

	endOffset = params.Offset + chunkSize

	// A retry can arrive after the server committed the chunk but before
	// the acknowledgement reached the agent.
	if params.Offset < session.DurableOffset {
		// A retry must be fully contained in the durable prefix. Partial
		// overlap is ambiguous and is rejected.
		if endOffset > session.DurableOffset {
			return ingestion.UploadChunkResult{}, ingestion.ErrChunkConflict
		}

		existing := make([]byte, len(data))
		n, readErr := file.ReadAt(existing, params.Offset)
		if readErr != nil && !errors.Is(readErr, io.EOF) {
			return ingestion.UploadChunkResult{}, fmt.Errorf(
				"read existing staging bytes: %w", readErr,
			)
		}
		if n != len(existing) {
			return ingestion.UploadChunkResult{}, ingestion.ErrStagingRecoveryRequired
		}

		if !bytes.Equal(existing, data) {
			return ingestion.UploadChunkResult{}, ingestion.ErrChunkConflict
		}

		return ingestion.UploadChunkResult{
			DurableOffset: session.DurableOffset,
			Duplicate:     true,
		}, nil
	}

	if params.Offset > session.DurableOffset {
		return ingestion.UploadChunkResult{}, ingestion.ErrChunkGap
	}

	// params.Offset == session.DurableOffset: this is the next new chunk.
	if err := ctx.Err(); err != nil {
		return ingestion.UploadChunkResult{}, err
	}

	reservation, err := s.admission.ReserveStaging(s.quota, growth)
	if err != nil {
		return ingestion.UploadChunkResult{}, err
	}
	settled := false

	defer func() {
		if settled {
			return
		}
		// Unknown outcome: reconcile from the  file size if we can.
		// If stat fails, keep the reservation(conservative; recovery recomputes)
		if info, err := file.Stat(); err != nil {
			_ = reservation.Finish(max(info.Size()-oldSize, 0))
		}
	}()

	n, err := file.WriteAt(data, params.Offset)
	if err != nil {
		return ingestion.UploadChunkResult{}, fmt.Errorf("write staging chunk: %w", err)
	}
	if n != len(data) {
		return ingestion.UploadChunkResult{}, io.ErrShortWrite
	}

	if err := file.Sync(); err != nil {
		return ingestion.UploadChunkResult{}, fmt.Errorf("sync staging chunk: %w", err)
	}

	// Update for real file size
	actualInfo, statErr := file.Stat()
	if statErr != nil {
		// Keep the reservation. Releasing it without knowing the
		// physical file size could undercount staging disk usage.
		return ingestion.UploadChunkResult{}, statErr
	}

	actualGrowth := actualInfo.Size() - oldSize
	actualGrowth = max(actualGrowth, 0)

	if err := reservation.Finish(actualGrowth); err != nil {
		return ingestion.UploadChunkResult{}, err
	}

	settled = true

	// If cancellation happens after Sync but before this CAS, the file
	// may contain an uncommitted tail. The next request or recovery pass
	// truncates it to the database's authoritative durable offset.
	if err := ctx.Err(); err != nil {
		return ingestion.UploadChunkResult{}, err
	}

	if err := s.repo.AdvanceOffset(
		ctx,
		ingestion.AdvanceUploadOffsetParams{
			AgentID:        params.AgentID,
			SessionID:      params.SessionID,
			ExpectedOffset: session.DurableOffset,
			NewOffset:      endOffset,
		},
		s.now(),
	); err != nil {
		return ingestion.UploadChunkResult{}, err
	}

	return ingestion.UploadChunkResult{
		DurableOffset: endOffset,
	}, nil
}

func (s *UploadChunkService) openStagingFile(sessionID string, durableOffset int64) (staging.File, error) {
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
		return nil, ingestion.ErrStagingRecoveryRequired
	}

	file, err = s.staging.Create(sessionID)
	if err != nil {
		return nil, err
	}

	return file, nil
}
