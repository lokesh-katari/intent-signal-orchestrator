package main

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/conversion-ai/intent-signal-orchestrator/config"
	"github.com/conversion-ai/intent-signal-orchestrator/delivery"
	"github.com/conversion-ai/intent-signal-orchestrator/ingestion"
	"github.com/conversion-ai/intent-signal-orchestrator/store"
	"github.com/conversion-ai/intent-signal-orchestrator/tools"
	"github.com/conversion-ai/intent-signal-orchestrator/workflow"
)

func main() {
	// ── Load Configuration ───────────────────────────────────────────
	cfg, err := config.Load()
	if err != nil {
		slog.Error("failed to load configuration", "error", err)
		os.Exit(1)
	}

	// Configure structured logging
	logHandler := slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{
		Level: cfg.LogLevel,
	})
	slog.SetDefault(slog.New(logHandler))

	cfg.Validate()

	// ── Initialize Components ────────────────────────────────────────
	// 1. Conversion Store (simulated PostgreSQL)
	convStore := store.NewConversionStore()

	// 2. MCP Tool Registry
	toolReg := tools.NewRegistry()
	toolReg.Register(tools.NewBrandVoiceTool())
	toolReg.Register(tools.NewEmailGeneratorTool())

	// 3. Slack Delivery Client
	slackClient := delivery.NewSlackClient(cfg.SlackWebhookURL)

	// 4. SSE Event Bus — broadcasts workflow state transitions to connected dashboard clients
	eventBus := workflow.NewEventBus()

	// 5. Workflow Orchestrator
	orchestrator := workflow.NewOrchestrator(cfg, convStore, toolReg, slackClient, eventBus)

	// ── Start Orchestrator ───────────────────────────────────────────
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go orchestrator.Start(ctx)

	// ── Configure HTTP Server ────────────────────────────────────────
	mux := http.NewServeMux()

	// Register API routes
	handler := ingestion.NewHandler(orchestrator, convStore)
	handler.RegisterRoutes(mux)

	// Add request logging middleware
	loggedMux := loggingMiddleware(mux)

	server := &http.Server{
		Addr:         ":" + cfg.Port,
		Handler:      loggedMux,
		ReadTimeout:  10 * time.Second,
		WriteTimeout: 30 * time.Second,
		IdleTimeout:  60 * time.Second,
	}

	// ── Start HTTP Server ────────────────────────────────────────────
	go func() {
		slog.Info("🚀 Intent-Signal Orchestrator started",
			"addr", fmt.Sprintf("http://localhost:%s", cfg.Port),
		)
		printBanner(cfg)

		if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			slog.Error("HTTP server error", "error", err)
			os.Exit(1)
		}
	}()

	// ── Graceful Shutdown ────────────────────────────────────────────
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	sig := <-quit

	slog.Info("shutdown signal received",
		"signal", sig.String(),
	)

	// Cancel the orchestrator context (stops accepting new workflows, waits for active ones)
	cancel()

	// Shutdown HTTP server with a timeout
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer shutdownCancel()

	if err := server.Shutdown(shutdownCtx); err != nil {
		slog.Error("HTTP server shutdown error", "error", err)
	}

	slog.Info("👋 Intent-Signal Orchestrator stopped gracefully")
}

// loggingMiddleware wraps an http.Handler with request/response logging.
func loggingMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()

		// Wrap response writer to capture status code
		wrapped := &statusRecorder{ResponseWriter: w, statusCode: http.StatusOK}
		next.ServeHTTP(wrapped, r)

		slog.Info("HTTP request",
			"method", r.Method,
			"path", r.URL.Path,
			"status", wrapped.statusCode,
			"duration", time.Since(start).String(),
			"remote", r.RemoteAddr,
		)
	})
}

type statusRecorder struct {
	http.ResponseWriter
	statusCode int
}

func (r *statusRecorder) WriteHeader(code int) {
	r.statusCode = code
	r.ResponseWriter.WriteHeader(code)
}

// Flush delegates to the underlying ResponseWriter's Flush method.
// This is critical for SSE streaming — without it, the Flusher type assertion
// in the SSE handler fails and returns 500.
func (r *statusRecorder) Flush() {
	if f, ok := r.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

// printBanner displays a startup banner with quick-start instructions.
func printBanner(cfg *config.Config) {
	fmt.Println()
	fmt.Println("╔══════════════════════════════════════════════════════════════╗")
	fmt.Println("║           Intent-Signal Orchestrator v1.0.0                 ║")
	fmt.Println("║           Conversion.ai — GTM Engineering                  ║")
	fmt.Println("╠══════════════════════════════════════════════════════════════╣")
	fmt.Println("║                                                             ║")
	fmt.Println("║  Endpoints:                                                 ║")
	fmt.Printf("║    GET  /health                — Liveness probe             ║\n")
	fmt.Printf("║    POST /api/v1/events         — Ingest intent signal       ║\n")
	fmt.Printf("║    POST /api/v1/convert        — Mark user as converted     ║\n")
	fmt.Printf("║    GET  /api/v1/status/{id}    — Check workflow status      ║\n")
	fmt.Println("║                                                             ║")
	fmt.Printf("║  Grace Period: %s                                       ║\n", formatDuration(cfg.GracePeriod))
	fmt.Printf("║  Slack:        %s                                      ║\n", boolIcon(cfg.SlackWebhookURL != ""))
	fmt.Println("║                                                             ║")
	fmt.Println("║  Quick test:                                                ║")
	fmt.Println("║    curl -X POST http://localhost:8080/api/v1/events \\       ║")
	fmt.Println("║      -H 'Content-Type: application/json' \\                 ║")
	fmt.Println("║      -d '{\"event_id\":\"e1\",\"user_id\":\"u1\",               ║")
	fmt.Println("║           \"email\":\"test@example.com\",                      ║")
	fmt.Println("║           \"signal\":\"pricing_page_visit\"}'                  ║")
	fmt.Println("║                                                             ║")
	fmt.Println("╚══════════════════════════════════════════════════════════════╝")
	fmt.Println()
}

func formatDuration(d time.Duration) string {
	return fmt.Sprintf("%-6s", d.String())
}

func boolIcon(b bool) string {
	if b {
		return "✅ configured"
	}
	return "⚠️  stdout mode"
}
