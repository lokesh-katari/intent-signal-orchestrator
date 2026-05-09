package ingestion

import (
	_ "embed"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/conversion-ai/intent-signal-orchestrator/models"
	"github.com/conversion-ai/intent-signal-orchestrator/store"
	"github.com/conversion-ai/intent-signal-orchestrator/workflow"
)

//go:embed static/dashboard.html
var dashboardHTML []byte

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
	// Dashboard UI
	mux.HandleFunc("GET /", h.ServeDashboard)

	// API endpoints
	mux.HandleFunc("GET /health", h.Health)
	mux.HandleFunc("POST /api/v1/events", h.IngestEvent)
	mux.HandleFunc("POST /api/v1/convert", h.MarkConverted)
	mux.HandleFunc("GET /api/v1/status/{event_id}", h.GetStatus)
	mux.HandleFunc("GET /api/v1/workflows", h.ListWorkflows)

	// SSE real-time stream
	mux.HandleFunc("GET /api/v1/stream", h.StreamSSE)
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

	// Broadcast conversion to connected dashboard clients so any active
	// workflow cards for this user show an immediate "converted" indicator,
	// not just when the grace period ends and the conversion check runs.
	h.orchestrator.BroadcastConversion(req.UserID)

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

// ServeDashboard serves the embedded HTML dashboard at GET /.
// The HTML is compiled into the binary via go:embed — no file serving needed at runtime.
func (h *Handler) ServeDashboard(w http.ResponseWriter, r *http.Request) {
	// Only serve dashboard at exact root path
	if r.URL.Path != "/" {
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Write(dashboardHTML)
}

// ListWorkflows returns all tracked workflow states as a JSON array.
// GET /api/v1/workflows
// Used by the dashboard for initial state hydration on page load.
func (h *Handler) ListWorkflows(w http.ResponseWriter, r *http.Request) {
	states := h.orchestrator.ListWorkflows()
	if states == nil {
		states = make([]*models.WorkflowState, 0)
	}
	writeJSON(w, http.StatusOK, models.APIResponse{
		Status: "ok",
		Data:   states,
	})
}

// StreamSSE implements Server-Sent Events for real-time workflow monitoring.
// GET /api/v1/stream
//
// Design rationale:
//   - SSE over WebSockets: unidirectional (server→client) is all we need,
//     zero external dependencies, native browser EventSource support.
//   - Each connected client subscribes to the EventBus and receives JSON
//     payloads for every workflow state transition.
//   - On client disconnect (context cancelled), we unsubscribe to prevent leaks.
func (h *Handler) StreamSSE(w http.ResponseWriter, r *http.Request) {
	// SSE requires the ResponseWriter to support flushing
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "SSE not supported", http.StatusInternalServerError)
		return
	}

	// Set SSE headers — these tell the browser to keep the connection open
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("Access-Control-Allow-Origin", "*")

	// Subscribe to the event bus
	eventBus := h.orchestrator.GetEventBus()
	ch := eventBus.Subscribe()
	defer eventBus.Unsubscribe(ch)

	slog.Info("SSE client connected", "remote", r.RemoteAddr)

	// Send initial keepalive so the browser knows the connection is established
	fmt.Fprintf(w, "event: connected\ndata: {\"status\":\"connected\"}\n\n")
	flusher.Flush()

	// Stream events until client disconnects
	for {
		select {
		case update, ok := <-ch:
			if !ok {
				// Channel closed — bus shut down
				return
			}
			data, err := json.Marshal(update)
			if err != nil {
				slog.Error("failed to marshal SSE event", "error", err)
				continue
			}
			// SSE format: "data: {json}\n\n"
			fmt.Fprintf(w, "event: workflow_update\ndata: %s\n\n", data)
			flusher.Flush()

		case <-r.Context().Done():
			// Client disconnected
			slog.Info("SSE client disconnected", "remote", r.RemoteAddr)
			return
		}
	}
}
