package workflow

import (
	"log/slog"
	"sync"
	"time"

	"github.com/conversion-ai/intent-signal-orchestrator/models"
)

// WorkflowUpdate represents a single state transition event broadcasted to SSE clients.
// This is the payload that the frontend receives in real-time to animate workflow progression.
type WorkflowUpdate struct {
	EventID    string              `json:"event_id"`
	UserID     string              `json:"user_id"`
	Signal     string              `json:"signal"`
	Step       models.WorkflowStep `json:"step"`
	Timestamp  time.Time           `json:"timestamp"`
	Error      string              `json:"error,omitempty"`
	EmailDraft *models.EmailDraft  `json:"email_draft,omitempty"` // Populated only on delivery step
}

// EventBus implements a publish-subscribe fan-out pattern for real-time SSE streaming.
//
// Design rationale:
//   - We use a slice of channels (not a map) because subscriber identity doesn't matter —
//     each SSE client just needs a read-only channel.
//   - sync.RWMutex protects the subscriber list: Publish takes a read lock (concurrent publishes OK),
//     Subscribe/Unsubscribe take write locks (rare operations).
//   - Non-blocking sends (select/default) prevent a slow or disconnected client from blocking
//     the orchestrator's hot path. The client's channel buffer absorbs transient slowness.
type EventBus struct {
	mu          sync.RWMutex
	subscribers []chan WorkflowUpdate
}

// NewEventBus creates a new event bus with no subscribers.
func NewEventBus() *EventBus {
	return &EventBus{
		subscribers: make([]chan WorkflowUpdate, 0),
	}
}

// Subscribe creates a new subscriber channel and returns it.
// The channel is buffered (64 events) to absorb bursts without blocking the publisher.
// Callers MUST call Unsubscribe when done to prevent goroutine/channel leaks.
func (eb *EventBus) Subscribe() chan WorkflowUpdate {
	eb.mu.Lock()
	defer eb.mu.Unlock()

	// Buffer of 64 gives the SSE handler time to flush without losing events.
	// If a client falls behind by 64+ events, newer events are dropped for that client only.
	ch := make(chan WorkflowUpdate, 64)
	eb.subscribers = append(eb.subscribers, ch)

	slog.Debug("SSE client subscribed",
		"total_subscribers", len(eb.subscribers),
	)

	return ch
}

// Unsubscribe removes a subscriber channel and closes it.
// Called when an SSE client disconnects (HTTP request context cancelled).
func (eb *EventBus) Unsubscribe(ch chan WorkflowUpdate) {
	eb.mu.Lock()
	defer eb.mu.Unlock()

	for i, sub := range eb.subscribers {
		if sub == ch {
			// Swap-remove: O(1) instead of O(n) slice shift — order doesn't matter for subscribers
			eb.subscribers[i] = eb.subscribers[len(eb.subscribers)-1]
			eb.subscribers = eb.subscribers[:len(eb.subscribers)-1]
			close(ch)
			break
		}
	}

	slog.Debug("SSE client unsubscribed",
		"total_subscribers", len(eb.subscribers),
	)
}

// Publish broadcasts a workflow update to all connected SSE clients.
// Uses non-blocking sends — if a client's buffer is full, that event is dropped
// for that specific client only (other clients still receive it).
// This ensures the orchestrator's critical path is never blocked by slow consumers.
func (eb *EventBus) Publish(update WorkflowUpdate) {
	eb.mu.RLock()
	defer eb.mu.RUnlock()

	for _, ch := range eb.subscribers {
		select {
		case ch <- update:
			// Event delivered to subscriber
		default:
			// Subscriber buffer full — drop this event for this client.
			// This is intentional: we prioritize orchestrator throughput over
			// guaranteeing delivery to slow UI clients.
			slog.Warn("SSE client buffer full — dropping event",
				"event_id", update.EventID,
				"step", update.Step,
			)
		}
	}
}
