package tools

import (
	"context"
	"log/slog"
)

// NewBrandVoiceTool creates the "get-brand-voice" MCP tool.
// This simulates fetching brand guidelines from a CMS or brand management API.
// In production, this would call an actual Jasper/brand API endpoint.
func NewBrandVoiceTool() *Tool {
	return &Tool{
		Name:        "get-brand-voice",
		Description: "Retrieves the brand voice guidelines for generating on-brand content. Returns tone, style, and voice characteristics.",
		Execute: func(ctx context.Context, input map[string]string) (map[string]string, error) {
			company := input["company"]
			if company == "" {
				company = "Conversion.ai"
			}

			slog.Info("fetching brand voice",
				"company", company,
			)

			// Simulate API latency and response
			// In production: call Jasper Brand Voice API or internal CMS
			brandVoices := map[string]map[string]string{
				"Conversion.ai": {
					"voice": "Professional yet approachable. We speak with confidence backed by data, " +
						"but always in a way that empowers rather than intimidates. We're the expert friend " +
						"who makes complex things feel simple.",
					"tone":  "warm, confident, empowering",
					"style": "concise paragraphs, active voice, action-oriented CTAs",
					"avoid": "jargon without explanation, passive voice, fear-based messaging",
				},
			}

			voice, ok := brandVoices[company]
			if !ok {
				// Default brand voice for unknown companies
				voice = map[string]string{
					"voice": "Professional and helpful. Clear communication that builds trust.",
					"tone":  "friendly, professional",
					"style": "clear, concise, benefit-focused",
					"avoid": "overly technical language, aggressive sales tactics",
				}
			}

			return voice, nil
		},
	}
}
