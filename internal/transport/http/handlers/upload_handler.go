package handlers

import (
	"encoding/hex"
	"net/http"
	"strings"
	"time"

	"github.com/ashrixlabs/magnetar/internal/ingestion"
	"github.com/ashrixlabs/magnetar/internal/ingestion/adminservice"
)

type uploadHandler struct {
	admin *adminservice.AdminService
}

type uploadSessionResponse struct {
	ID                    string  `json:"id"`
	AgentID               string  `json:"agent_id"`
	SourceID              string  `json:"source_id"`
	RelativePath          string  `json:"relative_path"`
	ObservationGeneration int64   `json:"observation_generation"`
	ExpectedSize          int64   `json:"expected_size"`
	ExpectedSHA256        string  `json:"expected_sha256"`
	DurableOffset         int64   `json:"durable_offset"`
	State                 string  `json:"state"`
	RetryCount            int     `json:"retry_count"`
	LastErrorCode         *string `json:"last_error_code,omitempty"`
	LastErrorMessage      *string `json:"last_error_message,omitempty"`
	ExpiresAt             string  `json:"expires_at"`
	CreatedAt             string  `json:"created_at"`
	UpdatedAt             string  `json:"updated_at"`
}

type listUploadsResponse struct {
	Items      []uploadSessionResponse `json:"items"`
	NextCursor *string                 `json:"next_cursor"`
}

func toUploadSessionResponse(s ingestion.UploadSession) uploadSessionResponse {
	return uploadSessionResponse{
		ID:                    s.ID,
		AgentID:               s.AgentID,
		SourceID:              s.SourceID,
		RelativePath:          s.RelativePath,
		ObservationGeneration: s.ObservationGeneration,
		ExpectedSize:          s.ExpectedSize,
		ExpectedSHA256:        hex.EncodeToString(s.ExpectedSHA256),
		DurableOffset:         s.DurableOffset,
		State:                 string(s.State),
		RetryCount:            s.RetryCount,
		LastErrorCode:         s.LastErrorCode,
		LastErrorMessage:      s.LastErrorMessage,
		ExpiresAt:             s.ExpiresAt.UTC().Format(time.RFC3339Nano),
		CreatedAt:             s.CreatedAt.UTC().Format(time.RFC3339Nano),
		UpdatedAt:             s.UpdatedAt.UTC().Format(time.RFC3339Nano),
	}
}

func NewUploadHandler(admin *adminservice.AdminService) *uploadHandler {
	return &uploadHandler{
		admin: admin,
	}
}

func (h *uploadHandler) List(w http.ResponseWriter, r *http.Request) {
	limit, err := parseLimitParam(r)
	if err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", err.Error())
		return
	}

	var statusPtr *ingestion.UploadState
	if raw := strings.TrimSpace(r.URL.Query().Get("status")); raw != "" {
		st := ingestion.UploadState(strings.ToUpper(raw))
		statusPtr = &st
	}

	res, err := h.admin.ListUploads(r.Context(), ingestion.ListUploadsFilter{
		SourceID: r.URL.Query().Get("source_id"),
		AgentID:  r.URL.Query().Get("agent_id"),
		Status:   statusPtr,
		Limit:    limit,
		Cursor:   r.URL.Query().Get("cursor"),
	})
	if err != nil {
		mapServiceError(w, err)
		return
	}

	items := make([]uploadSessionResponse, 0, len(res.Items))
	for _, s := range res.Items {
		items = append(items, toUploadSessionResponse(s))
	}

	var nextCursor *string
	if res.NextCursor != "" {
		nextCursor = &res.NextCursor
	}

	writeJSON(w, http.StatusOK, listUploadsResponse{
		Items:      items,
		NextCursor: nextCursor,
	})
}

func (h *uploadHandler) Get(w http.ResponseWriter, r *http.Request) {
	uploadID := r.PathValue("upload_id")
	s, err := h.admin.GetUpload(r.Context(), uploadID)
	if err != nil {
		mapServiceError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, toUploadSessionResponse(s))
}
