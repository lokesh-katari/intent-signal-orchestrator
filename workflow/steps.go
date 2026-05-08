package workflow

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/conversion-ai/intent-signal-orchestrator/delivery"
	"github.com/conversion-ai/intent-signal-orchestrator/models"
	"github.com/conversion-ai/intent-signal-orchestrator/store"
	"github.com/conversion-ai/intent-signal-orchestrator/tools"
)

// StepGracePeriod waits for the configured grace period, allowing the user time to convert
// organically before triggering the re-engagement campaign.
// Respects context cancellation for graceful shutdown.
func StepGracePeriod(ctx context.Context, duration time.Duration) error {
	slog.Info("grace period started",
		"duration", duration,
	)

	select {
	case <-time.After(duration):
		slog.Info("grace period completed")
		return nil
	case <-ctx.Done():
		slog.Warn("grace period cancelled — context done")
		return ctx.Err()
	}
}

// StepCheckConversion queries the simulated PostgreSQL database to determine
// if the user has already converted during the grace period.
// Returns true if the user converted (workflow should exit), false otherwise.
func StepCheckConversion(convStore *store.ConversionStore, userID string) (bool, error) {
	converted := convStore.HasConverted(userID)

	slog.Info("conversion check completed",
		"user_id", userID,
		"converted", converted,
	)

	return converted, nil
}

// StepCallTools invokes the agentic tool chain using the Jasper MCP pattern:
// 1. get-brand-voice → retrieves brand guidelines
// 2. generate-personalized-email → creates a personalized re-engagement email
//
// Returns an EmailDraft ready for delivery, or an error if any tool fails.
func StepCallTools(ctx context.Context, registry *tools.Registry, event models.IntentEvent) (*models.EmailDraft, error) {
	// Step 1: Fetch brand voice
	slog.Info("calling get-brand-voice tool",
		"user_id", event.UserID,
	)

	brandResult, err := registry.Call(ctx, "get-brand-voice", map[string]string{
		"company": "Conversion.ai",
	})
	if err != nil {
		return nil, fmt.Errorf("get-brand-voice failed: %w", err)
	}

	// Step 2: Generate personalized email using brand voice + intent signal
	slog.Info("calling generate-personalized-email tool",
		"user_id", event.UserID,
		"signal", event.Signal,
	)

	emailResult, err := registry.Call(ctx, "generate-personalized-email", map[string]string{
		"user_id":     event.UserID,
		"email":       event.Email,
		"signal":      event.Signal,
		"brand_voice": brandResult["voice"],
		"tone":        brandResult["tone"],
	})
	if err != nil {
		return nil, fmt.Errorf("generate-personalized-email failed: %w", err)
	}

	draft := &models.EmailDraft{
		To:         event.Email,
		Subject:    emailResult["subject"],
		Body:       emailResult["body"],
		BrandVoice: brandResult["voice"],
		Signal:     event.Signal,
		UserID:     event.UserID,
	}

	slog.Info("email draft generated",
		"user_id", event.UserID,
		"subject", draft.Subject,
	)

	return draft, nil
}

// StepDeliver sends the finalized email draft to the configured Slack webhook.
func StepDeliver(ctx context.Context, client *delivery.SlackClient, draft *models.EmailDraft, event models.IntentEvent) error {
	slog.Info("delivering email draft to Slack",
		"user_id", draft.UserID,
		"subject", draft.Subject,
	)

	return client.SendEmailDraft(ctx, draft, event)
}

// withRetry wraps a function with exponential backoff retry logic.
// maxRetries is the number of additional attempts after the first failure.
// Respects context cancellation between retries.
func withRetry(ctx context.Context, stepName string, maxRetries int, fn func() error) error {
	var lastErr error

	for attempt := 0; attempt <= maxRetries; attempt++ {
		if err := fn(); err != nil {
			lastErr = err
			if attempt == maxRetries {
				slog.Error("step failed after all retries",
					"step", stepName,
					"attempts", attempt+1,
					"error", err,
				)
				return fmt.Errorf("%s failed after %d attempts: %w", stepName, attempt+1, lastErr)
			}

			backoff := time.Duration(1<<uint(attempt)) * time.Second
			slog.Warn("step failed, retrying",
				"step", stepName,
				"attempt", attempt+1,
				"backoff", backoff,
				"error", err,
			)

			select {
			case <-time.After(backoff):
				continue
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return nil
	}

	return lastErr
}
