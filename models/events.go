package models

import "time"

// IntentEvent represents an incoming high-intent user signal.
// These are ingested via the HTTP API and dispatched to the workflow orchestrator.
type IntentEvent struct {
	EventID   string            `json:"event_id"`
	UserID    string            `json:"user_id"`
	Email     string            `json:"email"`
	Signal    string            `json:"signal"`   // e.g., "pricing_page_visit", "demo_page_view"
	Metadata  map[string]string `json:"metadata"` // arbitrary key-value pairs
	Timestamp time.Time         `json:"timestamp"`
}

// WorkflowStep enumerates the durable execution steps.
type WorkflowStep string

const (
	StepPending         WorkflowStep = "pending"
	StepGracePeriod     WorkflowStep = "grace_period"
	StepConversionCheck WorkflowStep = "conversion_check"
	StepToolCalling     WorkflowStep = "tool_calling"
	StepDelivery        WorkflowStep = "delivery"
	StepCompleted       WorkflowStep = "completed"
	StepConverted       WorkflowStep = "converted"
	StepFailed          WorkflowStep = "failed"
)

// WorkflowState tracks the durable execution state of a single workflow instance.
type WorkflowState struct {
	EventID     string       `json:"event_id"`
	UserID      string       `json:"user_id"`
	Signal      string       `json:"signal"`
	CurrentStep WorkflowStep `json:"current_step"`
	StartedAt   time.Time    `json:"started_at"`
	CompletedAt *time.Time   `json:"completed_at,omitempty"`
	Error       string       `json:"error,omitempty"`
	Retries     int          `json:"retries"`
}

// EmailDraft is the output of the agentic tool chain — a ready-to-send re-engagement email.
type EmailDraft struct {
	To         string `json:"to"`
	Subject    string `json:"subject"`
	Body       string `json:"body"`
	BrandVoice string `json:"brand_voice"`
	Signal     string `json:"signal"`
	UserID     string `json:"user_id"`
}

// ConvertRequest is the payload for the /api/v1/convert endpoint.
type ConvertRequest struct {
	UserID string `json:"user_id"`
}

// APIResponse is a generic JSON response wrapper.
type APIResponse struct {
	Status  string      `json:"status"`
	Message string      `json:"message,omitempty"`
	Data    interface{} `json:"data,omitempty"`
}
