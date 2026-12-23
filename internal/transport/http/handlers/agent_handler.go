package handlers

import (
	"encoding/json"
	"net/http"
	"time"

	"github.com/ashrixlabs/magnetar/internal/agent"
)

const onlineHeartbeatWindow = 2 * time.Minute

type agentHandler struct {
	agents  *agent.AgentService
	sources *agent.SourceService
	now     func() time.Time
}

type agentSummaryResponse struct {
	ID               string  `json:"id"`
	Name             string  `json:"name"`
	Status           string  `json:"status"`
	ConnectionStatus string  `json:"connection_status"`
	ConfigRevision   int64   `json:"config_revision"`
	LastHeartbeat    *string `json:"last_heartbeat"`
	CreatedAt        string  `json:"created_at"`
	UpdatedAt        string  `json:"updated_at"`
}

type agentDetailResponse struct {
	ID               string           `json:"id"`
	Name             string           `json:"name"`
	Status           string           `json:"status"`
	ConnectionStatus string           `json:"connection_status"`
	ConfigRevision   int64            `json:"config_revision"`
	LastHeartbeat    *string          `json:"last_heartbeat"`
	CreatedAt        string           `json:"created_at"`
	UpdatedAt        string           `json:"updated_at"`
	Sources          []sourceResponse `json:"sources"`
}

type listAgentsResponse struct {
	Items      []agentSummaryResponse `json:"items"`
	NextCursor *string                `json:"next_cursor"`
}

type agentConfigResponse struct {
	AgentID   string                  `json:"agent_id"`
	Revision  int64                   `json:"revision"`
	Config    agent.AgentParsedConfig `json:"config"`
	CreatedAt string                  `json:"created_at"`
	UpdatedAt string                  `json:"updated_at"`
}

type listAgentConfigRevisionsResponse struct {
	Items      []agentConfigResponse `json:"items"`
	NextCursor *string               `json:"next_cursor"`
}

type rotateCredentialResponse struct {
	AgentID    string `json:"agent_id"`
	Credential string `json:"credential"`
}

func deriveConnectionStatus(a agent.Agent, now time.Time) string {
	if a.Status != agent.AgentStatusActive {
		return "disabled"
	}
	if a.LastSeenAt != nil && now.Sub(*a.LastSeenAt) <= onlineHeartbeatWindow {
		return "online"
	}
	return "offline"
}

func toAgentSummary(a agent.Agent, now time.Time) agentSummaryResponse {
	var lastHeartbeat *string
	if a.LastSeenAt != nil {
		formatted := a.LastSeenAt.UTC().Format(time.RFC3339Nano)
		lastHeartbeat = &formatted
	}
	return agentSummaryResponse{
		ID:               a.ID,
		Name:             a.Name,
		Status:           string(a.Status),
		ConnectionStatus: deriveConnectionStatus(a, now),
		ConfigRevision:   a.ConfigRevision,
		LastHeartbeat:    lastHeartbeat,
		CreatedAt:        a.CreatedAt.UTC().Format(time.RFC3339Nano),
		UpdatedAt:        a.UpdatedAt.UTC().Format(time.RFC3339Nano),
	}
}

func toAgentConfigResponse(c agent.AgentParsedConfig) agentConfigResponse {
	return agentConfigResponse{
		AgentID:   c.AgentID,
		Revision:  c.Revision,
		CreatedAt: c.CreatedAt.UTC().Format(time.RFC3339Nano),
		UpdatedAt: c.UpdatedAt.UTC().Format(time.RFC3339Nano),
	}
}

func NewAgentHandler(agents *agent.AgentService, sources *agent.SourceService, now func() time.Time) *agentHandler {
	return &agentHandler{
		agents:  agents,
		sources: sources,
		now:     now,
	}
}

func (h *agentHandler) List(w http.ResponseWriter, r *http.Request) {
	limit, err := parseLimitParam(r)
	if err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", err.Error())
		return
	}

	res, err := h.agents.List(r.Context(), agent.ListAgentsFilter{
		Limit:  limit,
		Cursor: r.URL.Query().Get("cursor"),
	})
	if err != nil {
		mapServiceError(w, err)
		return
	}

	now := h.now().UTC()
	items := make([]agentSummaryResponse, 0, len(res.Items))
	for _, a := range res.Items {
		items = append(items, toAgentSummary(a, now))
	}

	var nextCursor *string
	if res.NextCursor != "" {
		nextCursor = &res.NextCursor
	}

	writeJSON(w, http.StatusOK, listAgentsResponse{
		Items:      items,
		NextCursor: nextCursor,
	})
}

func (h *agentHandler) Get(w http.ResponseWriter, r *http.Request) {
	agentID := r.PathValue("agent_id")
	a, err := h.agents.GetByID(r.Context(), agentID)
	if err != nil {
		mapServiceError(w, err)
		return
	}

	sources, err := h.sources.ListByAgent(r.Context(), agentID)
	if err != nil {
		mapServiceError(w, err)
		return
	}

	srcResponses := make([]sourceResponse, 0, len(sources))
	for _, s := range sources {
		srcResponses = append(srcResponses, toSourceResponse(s))
	}

	summary := toAgentSummary(a, h.now().UTC())
	writeJSON(w, http.StatusOK, agentDetailResponse{
		ID:               summary.ID,
		Name:             summary.Name,
		Status:           summary.Status,
		ConnectionStatus: summary.ConnectionStatus,
		ConfigRevision:   summary.ConfigRevision,
		LastHeartbeat:    summary.LastHeartbeat,
		CreatedAt:        summary.CreatedAt,
		UpdatedAt:        summary.UpdatedAt,
		Sources:          srcResponses,
	})
}

func (h *agentHandler) GetConfig(w http.ResponseWriter, r *http.Request) {
	agentID := r.PathValue("agent_id")
	cfg, err := h.agents.GetCurrentConfig(r.Context(), agentID)
	if err != nil {
		mapServiceError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, toAgentConfigResponse(cfg))
}

func (h *agentHandler) ListConfigRevisions(w http.ResponseWriter, r *http.Request) {
	agentID := r.PathValue("agent_id")
	limit, err := parseLimitParam(r)
	if err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", err.Error())
		return
	}

	res, err := h.agents.ListConfigRevisions(r.Context(), agentID, limit, r.URL.Query().Get("cursor"))
	if err != nil {
		mapServiceError(w, err)
		return
	}

	items := make([]agentConfigResponse, 0, len(res.Items))
	for _, c := range res.Items {
		var parsedConfig agent.ParsedConfig
		err := json.Unmarshal(c.Config, &parsedConfig)
		if err != nil {
			mapServiceError(w, err)
			return
		}
		parsedAgent := agent.AgentParsedConfig{
			ID:        c.ID,
			AgentID:   c.AgentID,
			Config:    parsedConfig,
			CreatedAt: c.CreatedAt,
			UpdatedAt: c.UpdatedAt,
		}
		items = append(items, toAgentConfigResponse(parsedAgent))
	}

	var nextCursor *string
	if res.NextCursor != "" {
		nextCursor = &res.NextCursor
	}

	writeJSON(w, http.StatusOK, listAgentConfigRevisionsResponse{
		Items:      items,
		NextCursor: nextCursor,
	})
}

func (h *agentHandler) RotateCredential(w http.ResponseWriter, r *http.Request) {
	agentID := r.PathValue("agent_id")
	plaintext, err := h.agents.Rotate(r.Context(), agentID)
	if err != nil {
		mapServiceError(w, err)
		return
	}

	writeJSON(w, http.StatusOK, rotateCredentialResponse{
		AgentID:    agentID,
		Credential: plaintext,
	})
}
