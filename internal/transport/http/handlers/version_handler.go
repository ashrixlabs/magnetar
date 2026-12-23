package handlers

import (
	"encoding/hex"
	"fmt"
	"io"
	"net/http"
	"path/filepath"
	"strconv"
	"time"

	"github.com/ashrixlabs/magnetar/internal/ingestion"
	"github.com/ashrixlabs/magnetar/internal/ingestion/adminservice"
)

type versionHandler struct {
	admin *adminservice.AdminService
}

type versionResponse struct {
	ID                    string  `json:"id"`
	SourceID              string  `json:"source_id"`
	AgentID               string  `json:"agent_id"`
	SessionID             *string `json:"session_id,omitempty"`
	RelativePath          string  `json:"relative_path"`
	ObservationGeneration int64   `json:"observation_generation"`
	ContentSHA256         string  `json:"content_sha256"`
	SizeBytes             int64   `json:"size_bytes"`
	CommittedAt           string  `json:"committed_at"`
}

type listVersionsResponse struct {
	Items      []versionResponse `json:"items"`
	NextCursor *string           `json:"next_cursor"`
}

func toVersionResponse(v ingestion.IngestedVersion) versionResponse {
	return versionResponse{
		ID:                    v.ID,
		SourceID:              v.SourceID,
		AgentID:               v.AgentID,
		SessionID:             v.SessionID,
		RelativePath:          v.RelativePath,
		ObservationGeneration: v.ObservationGeneration,
		ContentSHA256:         hex.EncodeToString(v.ContentSHA256),
		SizeBytes:             v.SizeBytes,
		CommittedAt:           v.CommittedAt.UTC().Format(time.RFC3339Nano),
	}
}

func NewVersionHandler(admin *adminservice.AdminService) *versionHandler {
	return &versionHandler{
		admin: admin,
	}
}

func (h *versionHandler) List(w http.ResponseWriter, r *http.Request) {
	limit, err := parseLimitParam(r)
	if err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", err.Error())
		return
	}
	after, err := parseOptionalTimeParam(r, "after")
	if err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", err.Error())
		return
	}
	before, err := parseOptionalTimeParam(r, "before")
	if err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", err.Error())
		return
	}

	res, err := h.admin.ListVersions(r.Context(), ingestion.ListVersionsFilter{
		SourceID: r.URL.Query().Get("source_id"),
		AgentID:  r.URL.Query().Get("agent_id"),
		Path:     r.URL.Query().Get("path"),
		After:    after,
		Before:   before,
		Limit:    limit,
		Cursor:   r.URL.Query().Get("cursor"),
	})
	if err != nil {
		mapServiceError(w, err)
		return
	}

	items := make([]versionResponse, 0, len(res.Items))
	for _, v := range res.Items {
		items = append(items, toVersionResponse(v))
	}

	var nextCursor *string
	if res.NextCursor != "" {
		nextCursor = &res.NextCursor
	}

	writeJSON(w, http.StatusOK, listVersionsResponse{
		Items:      items,
		NextCursor: nextCursor,
	})
}

func (h *versionHandler) Get(w http.ResponseWriter, r *http.Request) {
	versionID := r.PathValue("version_id")
	v, err := h.admin.GetVersion(r.Context(), versionID)
	if err != nil {
		mapServiceError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, toVersionResponse(v))
}

func (h *versionHandler) GetContent(w http.ResponseWriter, r *http.Request) {
	versionID := r.PathValue("version_id")
	v, reader, err := h.admin.OpenVersionContent(r.Context(), versionID)
	if err != nil {
		mapServiceError(w, err)
		return
	}
	defer reader.Close()

	filename := filepath.Base(v.RelativePath)
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Length", strconv.FormatInt(v.SizeBytes, 10))
	w.Header().Set("ETag", fmt.Sprintf("%q", hex.EncodeToString(v.ContentSHA256)))
	w.Header().Set("Content-Disposition", fmt.Sprintf("inline; filename=%q", filename))
	w.WriteHeader(http.StatusOK)

	_, _ = io.Copy(w, reader)
}

// Get name and S3 Signed Url
func (h *versionHandler) GetSignedUrl(w http.ResponseWriter, r *http.Request) {
	versionID := r.PathValue("version_id")
	if r.URL.Query().Get("ttl") == "" {
		writeError(w, http.StatusBadRequest, "bad_request", "missing ttl")
		return
	}
	ttl, err := time.ParseDuration(r.URL.Query().Get("ttl"))
	if err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", "invalid ttl")
		return
	}
	v, signedUrl, err := h.admin.GetSignedUrl(r.Context(), versionID, ttl)
	if err != nil {
		mapServiceError(w, err)
		return
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"name":       v.RelativePath,
		"signed_url": signedUrl,
	})
}
