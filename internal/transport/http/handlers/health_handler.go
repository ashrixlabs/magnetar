package handlers

import (
	"context"
	"net/http"
	"time"
	// "github.com/ashrixlabs/magnetar/internal/background/reconciliation"
)

type HealthHandler struct {
	DbPing      func(context.Context) error
	StoragePing func(context.Context) error
	// metrics     *HTTPMetrics
	// Reconcile   *reconciliation.Metrics
	StartTime time.Time
}

func NewHealthHandler(dbPing func(context.Context) error, storagePing func(context.Context) error) *HealthHandler {
	return &HealthHandler{
		DbPing:      dbPing,
		StoragePing: storagePing,
		StartTime:   time.Now(),
	}
}

func (h *HealthHandler) Healthz(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (h *HealthHandler) Readyz(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()

	checks := map[string]string{}
	ready := true

	if h.DbPing != nil {
		if err := h.DbPing(ctx); err != nil {
			checks["database"] = "unavailable: " + err.Error()
			ready = false
		} else {
			checks["database"] = "ok"
		}
	}

	if h.StoragePing != nil {
		if err := h.StoragePing(ctx); err != nil {
			checks["object_storage"] = "unavailable: " + err.Error()
			ready = false
		} else {
			checks["object_storage"] = "ok"
		}
	}

	status := http.StatusOK
	overall := "ready"
	if !ready {
		status = http.StatusServiceUnavailable
		overall = "not_ready"
	}

	writeJSON(w, status, map[string]any{
		"status": overall,
		"checks": checks,
	})
}
