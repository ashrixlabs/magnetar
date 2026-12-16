package integration

import (
	"bytes"
	"io"
	"testing"
	"time"

	"github.com/ashrixlabs/magnetar/internal/ingestion"
	"github.com/ashrixlabs/magnetar/internal/storage/s3"
	pb "github.com/ashrixlabs/magnetar/proto/gen"
)

func TestHappyPath(t *testing.T) {
	h := NewHarness(t)
	ctx := h.Ctx(t)
	top := t // cleanups must outlive individual steps

	// 100003 bytes / 16 KiB chunks = 6 full chunks + a short tail.
	const chunkSize = 16 * 1024
	file := NewRandomFile(t, "docs/report.bin", 100_003)
	size := int64(len(file.Data))

	var sessionID, versionID, objectKey string

	// Fail fast if any test fails in the steps
	step := func(name string, fn func(t *testing.T)) {
		t.Helper()
		if !t.Run(name, fn) {
			t.FailNow()
		}
	}

	step("open_creates_new_session", func(t *testing.T) {
		resp, err := h.Client.OpenOrResumeUpload(ctx, &pb.OpenOrResumeUploadRequest{
			SourceId:              h.SourceID,
			RelativePath:          file.Path,
			ObservationGeneration: 1,
			ExpectedSize:          int64(len(file.Data)),
			ExpectedSha256:        file.SHA[:],
			SourceMtimeNs:         int64(1_700_000_000_000_000_000),
			SourceCtimeNs:         int64(1_700_000_000_000_000_001),
		})
		if err != nil {
			t.Fatalf("OpenOrResumeUpload(%s, gen %d): %v", file.Path, 1, err)
		}

		if resp.GetDisposition() != pb.OpenOrResumeUploadResponse_NEW_SESSION {
			t.Fatalf("disposition = %v, want NEW_SESSION", resp.GetDisposition())
		}
		if resp.GetSessionId() == "" {
			t.Fatal("session id is empty")
		}
		if resp.GetDurableOffset() != 0 {
			t.Fatalf("durable offset = %d, want 0", resp.GetDurableOffset())
		}
		if resp.GetState() != string(ingestion.UploadStateUploading) {
			t.Fatalf("state = %q, want UPLOADING", resp.GetState())
		}
		if !resp.GetExpiresAt().AsTime().After(time.Now()) {
			t.Fatalf("session already expired: %v", resp.GetExpiresAt().AsTime())
		}
		sessionID = resp.GetSessionId()
	})

	step("every_chunk_ack_is_durable", func(t *testing.T) {
		for off := 0; off < len(file.Data); {
			end := min(off+chunkSize, len(file.Data))

			resp, err := h.Client.UploadChunk(ctx, &pb.UploadChunkRequest{
				UploadSessionId: sessionID,
				Offset:          uint64(off),
				Data:            file.Data[off:end],
			})
			if err != nil {
				t.Fatalf("UploadChunk at offset %d: %v", off, err)
			}
			if resp.GetDuplicate() {
				t.Fatalf("offset %d: first send reported as duplicate", off)
			}

			// INV-008/010: the ACK, the database offset and the bytes on
			// disk must agree after every acknowledged chunk.
			if got := resp.GetDurableOffset(); got != uint64(end) {
				t.Fatalf("ACK offset = %d, want %d", got, end)
			}
			if got := h.Session(t, sessionID).DurableOffset; got != int64(end) {
				t.Fatalf("database durable_offset = %d, want %d", got, end)
			}
			if got := h.StagingSize(t, sessionID); got != int64(end) {
				t.Fatalf("staging file size = %d, want %d", got, end)
			}
			off = end
		}
	})

	step("exact_chunk_retry_is_idempotent", func(t *testing.T) {
		// A lost ACK makes the agent resend the last chunk (INV-013).
		lastStart := (len(file.Data) - 1) / chunkSize * chunkSize

		resp, err := h.Client.UploadChunk(ctx, &pb.UploadChunkRequest{
			UploadSessionId: sessionID,
			Offset:          uint64(lastStart),
			Data:            file.Data[lastStart:],
		})
		if err != nil {
			t.Fatalf("retry last chunk: %v", err)
		}
		if !resp.GetDuplicate() {
			t.Fatal("retry was not reported as duplicate")
		}
		if resp.GetDurableOffset() != uint64(size) {
			t.Fatalf("offset after retry = %d, want %d", resp.GetDurableOffset(), size)
		}
		if got := h.StagingSize(t, sessionID); got != size {
			t.Fatalf("staging size changed by retry: %d, want %d", got, size)
		}
	})

	step("finalize_commits_verified_content", func(t *testing.T) {
		if _, err := h.Client.FinalizeUpload(ctx, &pb.FinalizeUploadRequest{
			UploadSessionId: sessionID,
		}); err != nil {
			t.Fatalf("FinalizeUpload: %v", err)
		}
		// NOTE: FinalizeUploadResponse is currently empty (version_id,
		// sha256, file_size, committed_at are never set). Once the handler
		// fills it, assert it against the database record below.

		// INV-024/025: COMMITTED implies a verified object and a version.
		if got := h.Session(t, sessionID).State; got != ingestion.UploadStateCommitted {
			t.Fatalf("session state = %s, want COMMITTED", got)
		}

		version, err := h.DecoratedRepos.Versions.GetLatest(ctx, h.SourceID, file.Path)
		if err != nil {
			t.Fatalf("latest version: %v", err)
		}
		versionSessionID := *version.SessionID
		if versionSessionID != sessionID {
			t.Fatalf("version session = %s, want %s", versionSessionID, sessionID)
		}
		if version.AgentID != h.AgentID || version.ObservationGeneration != 1 {
			t.Fatalf("version agent/generation = %s/%d", version.AgentID, version.ObservationGeneration)
		}
		if !bytes.Equal(version.ContentSHA256, file.SHA[:]) || version.SizeBytes != size {
			t.Fatalf("version content = %x/%d, want %x/%d",
				version.ContentSHA256, version.SizeBytes, file.SHA, size)
		}
		versionID = version.ID

		// INV-022/026: content object exists under the deterministic key.
		content, err := h.DecoratedRepos.ContentObjects.GetBySHA256(ctx, file.SHA[:])
		if err != nil {
			t.Fatalf("content object: %v", err)
		}
		wantKey, err := s3.ObjectKey(file.SHA[:])
		if err != nil {
			t.Fatalf("derive object key: %v", err)
		}
		if content.ObjectKey != wantKey || content.SizeBytes != size {
			t.Fatalf("content object = %s/%d, want %s/%d",
				content.ObjectKey, content.SizeBytes, wantKey, size)
		}
		objectKey = content.ObjectKey
		// Promoted objects are not tracked by the fixture; remove ours.
		top.Cleanup(func() { _ = h.Objects.Delete(ctx, objectKey) })

		// The stored object verifies and is byte-identical to the source.
		ok, err := h.Objects.Verify(ctx, objectKey, file.SHA[:], size)
		if err != nil || !ok {
			t.Fatalf("object verify = %v, %v", ok, err)
		}
		body, err := h.Objects.Get(ctx, objectKey)
		if err != nil {
			t.Fatalf("get object: %v", err)
		}
		defer body.Close()
		stored, err := io.ReadAll(body)
		if err != nil {
			t.Fatalf("read object: %v", err)
		}
		if !bytes.Equal(stored, file.Data) {
			t.Fatalf("stored object differs from source (%d vs %d bytes)", len(stored), len(file.Data))
		}
	})

	step("resubmitting_same_observation_is_already_committed", func(t *testing.T) {
		resp, err := h.Client.OpenOrResumeUpload(ctx, &pb.OpenOrResumeUploadRequest{
			SourceId:              h.SourceID,
			RelativePath:          file.Path,
			ObservationGeneration: 1,
			ExpectedSize:          int64(len(file.Data)),
			ExpectedSha256:        file.SHA[:],
			SourceMtimeNs:         int64(1_700_000_000_000_000_000),
			SourceCtimeNs:         int64(1_700_000_000_000_000_001),
		})
		if err != nil {
			t.Fatalf("OpenOrResumeUpload(%s, gen %d): %v", file.Path, 1, err)
		}

		if resp.GetDisposition() != pb.OpenOrResumeUploadResponse_ALREADY_COMMITTED {
			t.Fatalf("disposition = %v, want ALREADY_COMMITTED", resp.GetDisposition())
		}
		if resp.GetVersionId() != versionID {
			t.Fatalf("version id = %q, want %q", resp.GetVersionId(), versionID)
		}
	})

	step("same_content_on_new_path_is_deduplicated", func(t *testing.T) {
		// The content object already exists, so no bytes are transferred.
		copyFile := TestFile{Path: "docs/copy.bin", Data: file.Data, SHA: file.SHA}
		resp, err := h.Client.OpenOrResumeUpload(ctx, &pb.OpenOrResumeUploadRequest{
			SourceId:              h.SourceID,
			RelativePath:          copyFile.Path,
			ObservationGeneration: 1,
			ExpectedSize:          int64(len(copyFile.Data)),
			ExpectedSha256:        copyFile.SHA[:],
			SourceMtimeNs:         int64(1_700_000_000_000_000_000),
			SourceCtimeNs:         int64(1_700_000_000_000_000_001),
		})

		if err != nil {
			t.Fatalf("OpenOrResumeUpload(%s, gen %d): %v", file.Path, 1, err)
		}

		if resp.GetDisposition() != pb.OpenOrResumeUploadResponse_COMMITTED_DEDUPLICATED {
			t.Fatalf("disposition = %v, want COMMITTED_DEDUPLICATED", resp.GetDisposition())
		}
		if resp.GetVersionId() == "" || resp.GetVersionId() == versionID {
			t.Fatalf("version id = %q, want a new version", resp.GetVersionId())
		}

		version, err := h.DecoratedRepos.Versions.GetLatest(ctx, h.SourceID, copyFile.Path)
		if err != nil {
			t.Fatalf("latest version of copy: %v", err)
		}

		if version.RelativePath != copyFile.Path {
			t.Fatalf("expected version relative path %v; got %v", copyFile.Path, version.RelativePath)
		}
		if !bytes.Equal(version.ContentSHA256, file.SHA[:]) {
			t.Fatalf("copy points at %x, want %x", version.ContentSHA256, file.SHA)
		}

		// Still exactly one content object under the same key (INV-026).
		content, err := h.DecoratedRepos.ContentObjects.GetBySHA256(ctx, file.SHA[:])
		if err != nil || content.ObjectKey != objectKey {
			t.Fatalf("content object after dedupe = %+v, %v", content, err)
		}
	})

	step("new_generation_keeps_both_logical_versions", func(t *testing.T) {
		// Same path, newer generation, unchanged content: a new logical
		// version that reuses the object (INV-027).
		resp, err := h.Client.OpenOrResumeUpload(ctx, &pb.OpenOrResumeUploadRequest{
			SourceId:              h.SourceID,
			RelativePath:          file.Path,
			ObservationGeneration: 2,
			ExpectedSize:          int64(len(file.Data)),
			ExpectedSha256:        file.SHA[:],
			SourceMtimeNs:         int64(1_700_000_000_000_000_000),
			SourceCtimeNs:         int64(1_700_000_000_000_000_001),
		})
		if err != nil {
			t.Fatalf("OpenOrResumeUpload(%s, gen %d): %v", file.Path, 1, err)
		}

		if resp.GetDisposition() != pb.OpenOrResumeUploadResponse_COMMITTED_DEDUPLICATED {
			t.Fatalf("disposition = %v, want COMMITTED_DEDUPLICATED", resp.GetDisposition())
		}

		versions, err := h.DecoratedRepos.Versions.ListByPath(ctx, h.SourceID, file.Path, 10)
		if err != nil {
			t.Fatalf("list versions: %v", err)
		}
		generations := map[int64]bool{}
		for _, v := range versions {
			generations[v.ObservationGeneration] = true
		}
		if len(versions) != 2 || !generations[1] || !generations[2] {
			t.Fatalf("versions = %d, generations = %v, want generations 1 and 2", len(versions), generations)
		}
	})
}
