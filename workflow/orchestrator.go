package workflow

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/conversion-ai/intent-signal-orchestrator/config"
	"github.com/conversion-ai/intent-signal-orchestrator/delivery"
	"github.com/conversion-ai/intent-signal-orchestrator/models"
	"github.com/conversion-ai/intent-signal-orchestrator/store"
	"github.com/conversion-ai/intent-signal-orchestrator/tools"
)

const (
	// eventChannelBuffer controls backpressure — reject events when full.
	eventChannelBuffer = 100

	// maxRetries is the default retry count for each workflow step.
	maxRetries = 3
)

// Orchestrator manages the lifecycle of durable workflow executions.
// Each incoming IntentEvent is dispatched to its own goroutine, which executes
// the workflow steps in sequence with retry logic and state tracking.
type Orchestrator struct {
	store     *store.ConversionStore
	toolReg   *tools.Registry
	delivery  *delivery.SlackClient
	config    *config.Config
	eventBus  *EventBus // SSE broadcast hub for real-time UI updates
	workflows sync.Map  // eventID -> *models.WorkflowState
	seenIDs   sync.Map  // eventID -> bool (deduplication)
	eventChan chan models.IntentEvent
	wg        sync.WaitGroup
}

// NewOrchestrator creates a new workflow orchestrator with all dependencies injected.
func NewOrchestrator(
	cfg *config.Config,
	convStore *store.ConversionStore,
	toolReg *tools.Registry,
	slackClient *delivery.SlackClient,
	eventBus *EventBus,
) *Orchestrator {
	return &Orchestrator{
		store:     convStore,
		toolReg:   toolReg,
		delivery:  slackClient,
		config:    cfg,
		eventBus:  eventBus,
		eventChan: make(chan models.IntentEvent, eventChannelBuffer),
	}
}

// Start launches the event consumer loop. It reads events from the buffered channel
// and spawns a goroutine for each one. Blocks until context is cancelled.
func (o *Orchestrator) Start(ctx context.Context) {
	slog.Info("orchestrator started",
		"buffer_size", eventChannelBuffer,
	)

	for {
		select {
		case event := <-o.eventChan:
			o.wg.Add(1)
			go func(evt models.IntentEvent) {
				defer o.wg.Done()
				o.runWorkflow(ctx, evt)
			}(event)
		case <-ctx.Done():
			slog.Info("orchestrator shutting down — waiting for active workflows")
			o.wg.Wait()
			slog.Info("all workflows completed — orchestrator stopped")
			return
		}
	}
}

// Dispatch sends an IntentEvent into the orchestrator pipeline.
// Returns an error if the event is a duplicate or if the channel is full (backpressure).
func (o *Orchestrator) Dispatch(event models.IntentEvent) error {
	// Deduplication check
	if _, loaded := o.seenIDs.LoadOrStore(event.EventID, true); loaded {
		return fmt.Errorf("duplicate event: %s", event.EventID)
	}

	// Initialize workflow state
	state := &models.WorkflowState{
		EventID:     event.EventID,
		UserID:      event.UserID,
		Signal:      event.Signal,
		CurrentStep: models.StepPending,
		StartedAt:   time.Now(),
	}
	o.workflows.Store(event.EventID, state)

	// Try to enqueue — non-blocking to enforce backpressure
	select {
	case o.eventChan <- event:
		slog.Info("event dispatched to orchestrator",
			"event_id", event.EventID,
			"user_id", event.UserID,
			"signal", event.Signal,
		)
		return nil
	default:
		// Channel full — clean up and reject
		o.seenIDs.Delete(event.EventID)
		o.workflows.Delete(event.EventID)
		return fmt.Errorf("orchestrator at capacity — try again later")
	}
}

// GetState returns the current workflow state for a given event ID.
func (o *Orchestrator) GetState(eventID string) (*models.WorkflowState, bool) {
	val, ok := o.workflows.Load(eventID)
	if !ok {
		return nil, false
	}
	return val.(*models.WorkflowState), true
}

// ListWorkflows returns all tracked workflow states.
// Used by GET /api/v1/workflows to populate the dashboard on initial load.
func (o *Orchestrator) ListWorkflows() []*models.WorkflowState {
	var states []*models.WorkflowState
	o.workflows.Range(func(key, value interface{}) bool {
		states = append(states, value.(*models.WorkflowState))
		return true
	})
	return states
}

// GetEventBus returns the event bus for SSE handlers to subscribe to.
func (o *Orchestrator) GetEventBus() *EventBus {
	return o.eventBus
}

// BroadcastConversion finds all workflows for the given user ID and broadcasts
// a "user_converted" event via SSE. This provides instant visual feedback on the
// dashboard when the Convert button is clicked, without waiting for the grace
// period to end and the conversion check to run.
func (o *Orchestrator) BroadcastConversion(userID string) {
	if o.eventBus == nil {
		return
	}
	// Broadcast a user-level conversion event — the dashboard uses this to
	// immediately mark any active workflow card for this user as "converting"
	o.eventBus.Publish(WorkflowUpdate{
		EventID:   "",
		UserID:    userID,
		Step:      "user_converted",
		Timestamp: time.Now(),
	})
}

// runWorkflow executes the full durable workflow for a single IntentEvent.
// Each step is executed in sequence with state updates and retry logic.
// Panics are recovered to prevent a single workflow from crashing the service.
func (o *Orchestrator) runWorkflow(ctx context.Context, event models.IntentEvent) {
	// Panic recovery — a single bad workflow should not take down the service
	defer func() {
		if r := recover(); r != nil {
			slog.Error("workflow panicked — recovered",
				"event_id", event.EventID,
				"panic", fmt.Sprintf("%v", r),
			)
			o.updateState(event.EventID, models.StepFailed, fmt.Sprintf("panic: %v", r))
		}
	}()

	logger := slog.With(
		"event_id", event.EventID,
		"user_id", event.UserID,
		"signal", event.Signal,
	)

	logger.Info("▶ workflow started")

	// ── Step 1: Grace Period ──────────────────────────────────────────
	o.updateState(event.EventID, models.StepGracePeriod, "")
	logger.Info("⏳ step 1/4: grace period",
		"duration", o.config.GracePeriod,
	)

	if err := StepGracePeriod(ctx, o.config.GracePeriod); err != nil {
		logger.Error("workflow cancelled during grace period", "error", err)
		o.updateState(event.EventID, models.StepFailed, err.Error())
		return
	}

	// ── Step 2: Conversion Check ─────────────────────────────────────
	o.updateState(event.EventID, models.StepConversionCheck, "")
	logger.Info("🔍 step 2/4: conversion check")

	converted, err := StepCheckConversion(o.store, event.UserID)
	if err != nil {
		logger.Error("conversion check failed", "error", err)
		o.updateState(event.EventID, models.StepFailed, err.Error())
		return
	}

	if converted {
		logger.Info("✅ user already converted — workflow complete (no re-engagement needed)")
		o.updateState(event.EventID, models.StepConverted, "")
		o.completeWorkflow(event.EventID)
		return
	}

	logger.Info("❌ user has NOT converted — proceeding to re-engagement")

	// ── Step 3: Agentic Tool Calling ─────────────────────────────────
	o.updateState(event.EventID, models.StepToolCalling, "")
	logger.Info("🤖 step 3/4: agentic tool calling (MCP pattern)")

	var draft *models.EmailDraft
	err = withRetry(ctx, "tool_calling", maxRetries, func() error {
		var toolErr error
		draft, toolErr = StepCallTools(ctx, o.toolReg, event)
		return toolErr
	})
	if err != nil {
		logger.Error("tool calling failed after retries", "error", err)
		o.updateState(event.EventID, models.StepFailed, err.Error())
		return
	}

	// ── Step 4: Slack Delivery ───────────────────────────────────────
	o.updateState(event.EventID, models.StepDelivery, "")
	logger.Info("📬 step 4/4: delivering to Slack")

	err = withRetry(ctx, "delivery", maxRetries, func() error {
		return StepDeliver(ctx, o.delivery, draft, event)
	})
	if err != nil {
		logger.Error("delivery failed after retries", "error", err)
		o.updateState(event.EventID, models.StepFailed, err.Error())
		return
	}

	// Broadcast the completed email draft to connected dashboard clients
	// so they can display the AI-generated email in the console panel
	if o.eventBus != nil && draft != nil {
		o.eventBus.Publish(WorkflowUpdate{
			EventID:    event.EventID,
			UserID:     event.UserID,
			Signal:     event.Signal,
			Step:       models.StepDelivery,
			Timestamp:  time.Now(),
			EmailDraft: draft,
		})
	}

	// ── Done ─────────────────────────────────────────────────────────
	o.updateState(event.EventID, models.StepCompleted, "")
	o.completeWorkflow(event.EventID)
	logger.Info("🎉 workflow completed successfully")
}

// updateState atomically updates the workflow state for a given event
// and broadcasts the transition to all connected SSE clients.
func (o *Orchestrator) updateState(eventID string, step models.WorkflowStep, errMsg string) {
	val, ok := o.workflows.Load(eventID)
	if !ok {
		return
	}
	state := val.(*models.WorkflowState)
	state.CurrentStep = step
	state.Error = errMsg
	o.workflows.Store(eventID, state)

	// Broadcast state change to all connected SSE dashboard clients
	if o.eventBus != nil {
		o.eventBus.Publish(WorkflowUpdate{
			EventID:   eventID,
			UserID:    state.UserID,
			Signal:    state.Signal,
			Step:      step,
			Timestamp: time.Now(),
			Error:     errMsg,
		})
	}
}

// completeWorkflow marks a workflow as finished with a completion timestamp.
func (o *Orchestrator) completeWorkflow(eventID string) {
	val, ok := o.workflows.Load(eventID)
	if !ok {
		return
	}
	state := val.(*models.WorkflowState)
	now := time.Now()
	state.CompletedAt = &now
	o.workflows.Store(eventID, state)
}
