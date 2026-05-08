package tools

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
)

// NewEmailGeneratorTool creates the "generate-personalized-email" MCP tool.
// This simulates an AI-powered email generation service that creates personalized
// re-engagement emails based on the user's intent signal and brand voice.
func NewEmailGeneratorTool() *Tool {
	return &Tool{
		Name:        "generate-personalized-email",
		Description: "Generates a personalized re-engagement email based on the user's intent signal, applying brand voice guidelines for on-brand content.",
		Execute: func(ctx context.Context, input map[string]string) (map[string]string, error) {
			userID := input["user_id"]
			email := input["email"]
			signal := input["signal"]
			brandVoice := input["brand_voice"]
			tone := input["tone"]

			if userID == "" || signal == "" {
				return nil, fmt.Errorf("missing required fields: user_id and signal")
			}

			slog.Info("generating personalized email",
				"user_id", userID,
				"signal", signal,
				"tone", tone,
			)

			// Select template based on intent signal type
			subject, body := generateEmailContent(signal, email, brandVoice, tone)

			return map[string]string{
				"subject": subject,
				"body":    body,
			}, nil
		},
	}
}

// generateEmailContent produces signal-specific email content.
// In production, this would call an LLM (e.g., Jasper API) with the brand voice as a system prompt.
func generateEmailContent(signal, email, brandVoice, tone string) (string, string) {
	firstName := extractName(email)

	switch signal {
	case "pricing_page_visit":
		return "Your ROI Awaits — Let's Find the Right Plan for You",
			fmt.Sprintf(`Hi %s,

We noticed you were exploring our pricing options — great move! Choosing the right plan is a big decision, and we want to make sure you have everything you need.

Here's what our customers typically see within the first 90 days:
• 3.2x increase in conversion rates
• 47%% reduction in campaign creation time
• 2.8x ROI on their investment

Every plan includes a 14-day free trial with full access — no credit card required.

Would you like a personalized walkthrough? Our team can show you exactly which plan fits your workflow in a quick 15-minute call.

[Book a Quick Call →]

Cheers,
The Conversion.ai Team

---
Brand Voice Applied: %s`, firstName, brandVoice)

	case "demo_page_view":
		return "See Conversion.ai in Action — Your Personal Demo Awaits",
			fmt.Sprintf(`Hi %s,

We saw you checking out our demo page — curiosity is the first step to transformation!

Instead of a generic walkthrough, let's make it personal. We'll build a live campaign using YOUR brand voice and show you real results in real time.

What you'll get in 20 minutes:
• A live campaign built with your brand guidelines
• Side-by-side comparison with your current workflow
• Custom ROI projection based on your team size

Spots fill up fast — grab yours before the week is out.

[Reserve My Demo →]

Best,
The Conversion.ai Team

---
Brand Voice Applied: %s`, firstName, brandVoice)

	case "feature_page_view":
		return "Unlock the Full Power of AI-Driven Campaigns",
			fmt.Sprintf(`Hi %s,

We noticed you diving deep into our feature set — you clearly know what you're looking for.

Here's a curated list of capabilities our power users love most:
• Brand Voice AI — Every piece of content sounds authentically you
• Workflow Orchestration — Automate multi-step campaigns with durable execution
• Intent Signals — Know exactly when prospects are ready to convert

The best part? These all work together seamlessly. Most teams are up and running in under an hour.

Want to see how it all connects? Let's chat.

[Start a Conversation →]

Warm regards,
The Conversion.ai Team

---
Brand Voice Applied: %s`, firstName, brandVoice)

	default:
		return fmt.Sprintf("We'd Love to Help You Get Started"),
			fmt.Sprintf(`Hi %s,

Thanks for your interest in Conversion.ai! We noticed you've been exploring what we offer, and we'd love to help you take the next step.

Whether you're looking to:
• Streamline your content creation
• Boost your conversion rates
• Scale your campaigns with AI

We're here to help. Reply to this email or book a quick call — we'd love to learn about your goals.

[Let's Connect →]

Best,
The Conversion.ai Team

---
Brand Voice Applied: %s`, firstName, brandVoice)
	}
}

// extractName attempts to derive a first name from an email address.
func extractName(email string) string {
	if email == "" {
		return "there"
	}
	parts := strings.Split(email, "@")
	if len(parts) == 0 {
		return "there"
	}
	name := parts[0]
	// Clean up common separators
	name = strings.ReplaceAll(name, ".", " ")
	name = strings.ReplaceAll(name, "_", " ")
	name = strings.ReplaceAll(name, "-", " ")
	// Capitalize first letter
	if len(name) > 0 {
		name = strings.ToUpper(name[:1]) + name[1:]
	}
	// Take only first name
	nameParts := strings.Fields(name)
	if len(nameParts) > 0 {
		return nameParts[0]
	}
	return "there"
}
