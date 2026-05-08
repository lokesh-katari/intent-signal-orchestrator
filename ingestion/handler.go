package ingestion

import (
	"encoding/json"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/conversion-ai/intent-signal-orchestrator/models"
	"github.com/conversion-ai/intent-signal-orchestrator/store"
	"github.com/conversion-ai/intent-signal-orchestrator/workflow"
)

// Handler holds the HTTP handlers for the signal ingestion API.
type Handler struct {
	orchestrator *workflow.Orchestrator
	store        *store.ConversionStore
}

// NewHandler creates a new ingestion handler with the given dependencies.
func NewHandler(orch *workflow.Orchestrator, convStore *store.ConversionStore) *Handler {
	return &Handler{
		orchestrator: orch,
		store:        convStore,
	}
}

// RegisterRoutes attaches all HTTP handlers to the given ServeMux.
func (h *Handler) RegisterRoutes(mux *http.ServeMux) {
	mux.HandleFunc("GET /health", h.Health)
	mux.HandleFunc("POST /api/v1/events", h.IngestEvent)
	mux.HandleFunc("POST /api/v1/convert", h.MarkConverted)
	mux.HandleFunc("GET /api/v1/status/{event_id}", h.GetStatus)
}

// Health is a simple liveness probe.
// GET /health
func (h *Handler) Health(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, models.APIResponse{
		Status:  "ok",
		Message: "Intent-Signal Orchestrator is running",
	})
}

// IngestEvent receives a high-intent signal and dispatches it to the workflow orchestrator.
// POST /api/v1/events
//
// Request body: IntentEvent JSON
// Response: 202 Accepted with event_id, or error
func (h *Handler) IngestEvent(w http.ResponseWriter, r *http.Request) {
	var event models.IntentEvent

	if err := json.NewDecoder(r.Body).Decode(&event); err != nil {
		writeJSON(w, http.StatusBadRequest, models.APIResponse{
			Status:  "error",
			Message: "Invalid JSON payload: " + err.Error(),
		})
		return
	}

	// Validate required fields
	if err := validateEvent(&event); err != nil {
		writeJSON(w, http.StatusUnprocessableEntity, models.APIResponse{
			Status:  "error",
			Message: err.Error(),
		})
		return
	}

	// Set timestamp if not provided
	if event.Timestamp.IsZero() {
		event.Timestamp = time.Now()
	}

	// Dispatch to orchestrator
	if err := h.orchestrator.Dispatch(event); err != nil {
		// Check if it's a duplicate
		if strings.Contains(err.Error(), "duplicate") {
			writeJSON(w, http.StatusConflict, models.APIResponse{
				Status:  "error",
				Message: err.Error(),
			})
			return
		}

		// Backpressure — service at capacity
		if strings.Contains(err.Error(), "capacity") {
			writeJSON(w, http.StatusServiceUnavailable, models.APIResponse{
				Status:  "error",
				Message: err.Error(),
			})
			return
		}

		writeJSON(w, http.StatusInternalServerError, models.APIResponse{
			Status:  "error",
			Message: "Failed to dispatch event: " + err.Error(),
		})
		return
	}

	slog.Info("event ingested",
		"event_id", event.EventID,
		"user_id", event.UserID,
		"signal", event.Signal,
	)

	writeJSON(w, http.StatusAccepted, models.APIResponse{
		Status:  "accepted",
		Message: "Event dispatched to workflow orchestrator",
		Data: map[string]string{
			"event_id": event.EventID,
			"status":   "pending",
		},
	})
}

// MarkConverted simulates a user completing a conversion (e.g., signing up, purchasing).
// POST /api/v1/convert
//
// Request body: {"user_id": "..."}
func (h *Handler) MarkConverted(w http.ResponseWriter, r *http.Request) {
	var req models.ConvertRequest

	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, models.APIResponse{
			Status:  "error",
			Message: "Invalid JSON payload: " + err.Error(),
		})
		return
	}

	if req.UserID == "" {
		writeJSON(w, http.StatusUnprocessableEntity, models.APIResponse{
			Status:  "error",
			Message: "user_id is required",
		})
		return
	}

	h.store.MarkConverted(req.UserID)

	slog.Info("user marked as converted via API",
		"user_id", req.UserID,
	)

	writeJSON(w, http.StatusOK, models.APIResponse{
		Status:  "ok",
		Message: "User marked as converted",
		Data: map[string]string{
			"user_id":   req.UserID,
			"converted": "true",
		},
	})
}

// GetStatus returns the current workflow state for a given event ID.
// GET /api/v1/status/{event_id}
func (h *Handler) GetStatus(w http.ResponseWriter, r *http.Request) {
	eventID := r.PathValue("event_id")
	if eventID == "" {
		writeJSON(w, http.StatusBadRequest, models.APIResponse{
			Status:  "error",
			Message: "event_id is required",
		})
		return
	}

	state, ok := h.orchestrator.GetState(eventID)
	if !ok {
		writeJSON(w, http.StatusNotFound, models.APIResponse{
			Status:  "error",
			Message: "Workflow not found for event_id: " + eventID,
		})
		return
	}

	writeJSON(w, http.StatusOK, models.APIResponse{
		Status: "ok",
		Data:   state,
	})
}

// validateEvent checks that all required fields are present in the IntentEvent.
func validateEvent(event *models.IntentEvent) error {
	var missing []string

	if event.EventID == "" {
		missing = append(missing, "event_id")
	}
	if event.UserID == "" {
		missing = append(missing, "user_id")
	}
	if event.Email == "" {
		missing = append(missing, "email")
	}
	if event.Signal == "" {
		missing = append(missing, "signal")
	}

	if len(missing) > 0 {
		return &validationError{fields: missing}
	}
	return nil
}

type validationError struct {
	fields []string
}

func (e *validationError) Error() string {
	return "missing required fields: " + strings.Join(e.fields, ", ")
}

// writeJSON is a helper to write JSON responses with proper headers.
func writeJSON(w http.ResponseWriter, status int, data interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(data); err != nil {
		slog.Error("failed to write JSON response", "error", err)
	}
}
