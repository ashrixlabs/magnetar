package handlers

import (
	"net/http"
	"strconv"
	"time"

	"github.com/ashrixlabs/magnetar/internal/agent"
)

type SourceHandler struct {
	Sources *agent.SourceService
}

type sourceResponse struct {
	ID              string `json:"id"`
	AgentID         string `json:"agent_id"`
	Name            string `json:"name"`
	RootPathLabel   string `json:"root_path_label"`
	IsActive        bool   `json:"is_active"`
	ScanIntervalSec int32  `json:"scan_interval_sec"`
	MaxFileBytes    int64  `json:"max_file_bytes"`
	CreatedAt       string `json:"created_at"`
	UpdatedAt       string `json:"updated_at"`
}

func toSourceResponse(s agent.Source) sourceResponse {
	return sourceResponse{
		ID:              s.ID,
		AgentID:         s.AgentID,
		Name:            s.Name,
		RootPathLabel:   s.RootPathLabel,
		IsActive:        s.Enabled,
		ScanIntervalSec: s.ScanIntervalSec,
		MaxFileBytes:    s.MaxFileBytes,
		CreatedAt:       s.CreatedAt.UTC().Format(time.RFC3339Nano),
		UpdatedAt:       s.UpdatedAt.UTC().Format(time.RFC3339Nano),
	}
}

type createSourceRequest struct {
	AgentID         string `json:"agent_id"`
	Name            string `json:"name"`
	RootPathLabel   string `json:"root_path_label"`
	ScanIntervalSec int32  `json:"scan_interval_sec"`
	MaxFileBytes    int64  `json:"max_file_bytes"`
}

type updateSourceRequest struct {
	Name            *string `json:"name"`
	RootPathLabel   *string `json:"root_path_label"`
	IsActive        *bool   `json:"is_active"`
	ScanIntervalSec *int32  `json:"scan_interval_sec"`
	MaxFileBytes    *int64  `json:"max_file_bytes"`
}

type listSourcesResponse struct {
	Items      []sourceResponse `json:"items"`
	NextCursor *string          `json:"next_cursor"`
}

func NewSourceHandler(sources *agent.SourceService) *SourceHandler {
	return &SourceHandler{
		Sources: sources,
	}
}

func (h *SourceHandler) Create(w http.ResponseWriter, r *http.Request) {
	var req createSourceRequest
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", "invalid JSON request body")
		return
	}

	created, err := h.Sources.Create(r.Context(), agent.CreateSourceParams{
		AgentID:         req.AgentID,
		Name:            req.Name,
		RootPathLabel:   req.RootPathLabel,
		ScanIntervalSec: req.ScanIntervalSec,
		MaxFileBytes:    req.MaxFileBytes,
	})
	if err != nil {
		mapServiceError(w, err)
		return
	}

	writeJSON(w, http.StatusCreated, toSourceResponse(created))
}

func (h *SourceHandler) List(w http.ResponseWriter, r *http.Request) {
	limit, err := parseLimitParam(r)
	if err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", err.Error())
		return
	}

	var isActive *bool
	if raw := r.URL.Query().Get("is_active"); raw != "" {
		parsed, err := strconv.ParseBool(raw)
		if err != nil {
			writeError(w, http.StatusBadRequest, "bad_request", "is_active must be a boolean")
			return
		}
		isActive = &parsed
	}

	res, err := h.Sources.List(r.Context(), agent.ListSourcesFilter{
		AgentID:  r.URL.Query().Get("agent_id"),
		IsActive: isActive,
		Limit:    limit,
		Cursor:   r.URL.Query().Get("cursor"),
	})
	if err != nil {
		mapServiceError(w, err)
		return
	}

	items := make([]sourceResponse, 0, len(res.Items))
	for _, s := range res.Items {
		items = append(items, toSourceResponse(s))
	}

	var nextCursor *string
	if res.NextCursor != "" {
		nextCursor = &res.NextCursor
	}

	writeJSON(w, http.StatusOK, listSourcesResponse{
		Items:      items,
		NextCursor: nextCursor,
	})
}

func (h *SourceHandler) Get(w http.ResponseWriter, r *http.Request) {
	sourceID := r.PathValue("source_id")
	src, err := h.Sources.GetByID(r.Context(), sourceID)
	if err != nil {
		mapServiceError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, toSourceResponse(src))
}

func (h *SourceHandler) Update(w http.ResponseWriter, r *http.Request) {
	sourceID := r.PathValue("source_id")
	var req updateSourceRequest
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", "invalid JSON request body")
		return
	}

	updated, err := h.Sources.Update(r.Context(), agent.UpdateSourceParams{
		ID:              sourceID,
		Name:            req.Name,
		RootPathLabel:   req.RootPathLabel,
		IsActive:        req.IsActive,
		ScanIntervalSec: req.ScanIntervalSec,
		MaxFileBytes:    req.MaxFileBytes,
	})
	if err != nil {
		mapServiceError(w, err)
		return
	}

	writeJSON(w, http.StatusOK, toSourceResponse(updated))
}

func (h *SourceHandler) Delete(w http.ResponseWriter, r *http.Request) {
	sourceID := r.PathValue("source_id")
	if err := h.Sources.Delete(r.Context(), sourceID); err != nil {
		mapServiceError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}
