package delivery

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"time"

	"github.com/conversion-ai/intent-signal-orchestrator/models"
)

// SlackClient handles sending messages to a Slack Incoming Webhook.
type SlackClient struct {
	webhookURL string
	httpClient *http.Client
}

// NewSlackClient creates a new Slack delivery client.
// If webhookURL is empty, messages will be logged to stdout instead.
func NewSlackClient(webhookURL string) *SlackClient {
	return &SlackClient{
		webhookURL: webhookURL,
		httpClient: &http.Client{
			Timeout: 10 * time.Second,
		},
	}
}

// slackMessage represents a Slack Block Kit message payload.
type slackMessage struct {
	Blocks []slackBlock `json:"blocks"`
}

type slackBlock struct {
	Type     string       `json:"type"`
	Text     *slackText   `json:"text,omitempty"`
	Elements []slackText  `json:"elements,omitempty"`
}

type slackText struct {
	Type string `json:"type"`
	Text string `json:"text"`
}

// SendEmailDraft sends a formatted email draft to the configured Slack webhook.
// If no webhook URL is configured, it logs the draft to stdout as a fallback.
func (c *SlackClient) SendEmailDraft(ctx context.Context, draft *models.EmailDraft, event models.IntentEvent) error {
	// Build the Slack Block Kit message
	msg := c.buildSlackMessage(draft, event)

	// Fallback to stdout if no webhook configured
	if c.webhookURL == "" {
		return c.logToStdout(draft, event)
	}

	// Marshal payload
	payload, err := json.Marshal(msg)
	if err != nil {
		return fmt.Errorf("failed to marshal Slack payload: %w", err)
	}

	// Send to Slack
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.webhookURL, bytes.NewReader(payload))
	if err != nil {
		return fmt.Errorf("failed to create Slack request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("Slack webhook request failed: %w", err)
	}
	defer resp.Body.Close()

	// Read response body for error reporting
	body, _ := io.ReadAll(resp.Body)

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("Slack webhook returned %d: %s", resp.StatusCode, string(body))
	}

	slog.Info("✅ email draft delivered to Slack",
		"user_id", draft.UserID,
		"subject", draft.Subject,
		"status", resp.StatusCode,
	)

	return nil
}

// buildSlackMessage constructs a rich Block Kit message for the email draft.
func (c *SlackClient) buildSlackMessage(draft *models.EmailDraft, event models.IntentEvent) slackMessage {
	return slackMessage{
		Blocks: []slackBlock{
			{
				Type: "header",
				Text: &slackText{
					Type: "plain_text",
					Text: "🚀 Intent-Signal Orchestrator — New Re-Engagement Email",
				},
			},
			{
				Type: "section",
				Text: &slackText{
					Type: "mrkdwn",
					Text: fmt.Sprintf("*Signal Detected:* `%s`\n*User:* `%s` (%s)\n*Event:* `%s`",
						event.Signal, event.UserID, draft.To, event.EventID),
				},
			},
			{
				Type: "divider",
			},
			{
				Type: "section",
				Text: &slackText{
					Type: "mrkdwn",
					Text: fmt.Sprintf("*📧 Subject:*\n%s", draft.Subject),
				},
			},
			{
				Type: "section",
				Text: &slackText{
					Type: "mrkdwn",
					Text: fmt.Sprintf("*📝 Email Body:*\n```\n%s\n```", draft.Body),
				},
			},
			{
				Type: "divider",
			},
			{
				Type: "context",
				Elements: []slackText{
					{
						Type: "mrkdwn",
						Text: fmt.Sprintf("🎯 Brand Voice: _%s_", truncate(draft.BrandVoice, 100)),
					},
					{
						Type: "mrkdwn",
						Text: fmt.Sprintf("⏰ Generated at: %s", time.Now().Format(time.RFC3339)),
					},
				},
			},
		},
	}
}

// logToStdout is the fallback delivery method when no Slack webhook is configured.
func (c *SlackClient) logToStdout(draft *models.EmailDraft, event models.IntentEvent) error {
	slog.Info("═══════════════════════════════════════════════════════════")
	slog.Info("📬 EMAIL DRAFT (Slack webhook not configured — logging to stdout)")
	slog.Info("═══════════════════════════════════════════════════════════")
	slog.Info("signal detected",
		"signal", event.Signal,
		"user_id", event.UserID,
		"email", draft.To,
		"event_id", event.EventID,
	)
	slog.Info("email content",
		"subject", draft.Subject,
	)
	fmt.Println("\n--- EMAIL BODY START ---")
	fmt.Println(draft.Body)
	fmt.Println("--- EMAIL BODY END ---\n")
	slog.Info("brand voice applied",
		"voice", truncate(draft.BrandVoice, 120),
	)
	slog.Info("═══════════════════════════════════════════════════════════")
	return nil
}

// truncate shortens a string to maxLen characters, appending "..." if truncated.
func truncate(s string, maxLen int) string {
	if len(s) <= maxLen {
		return s
	}
	return s[:maxLen-3] + "..."
}

// slackBlock with type "divider" needs no other fields, so we handle it as a special case.
func init() {
	// Ensure divider blocks serialize correctly
	_ = slackBlock{Type: "divider"}
}
