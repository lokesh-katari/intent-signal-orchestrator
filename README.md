# 🚀 Intent-Signal Orchestrator

A Go-based service that automates revenue workflows by listening for high-intent user signals and orchestrating durable re-engagement campaigns using AI.

**Built for Conversion.ai — GTM Engineering**

## Architecture

```
HTTP Ingestion ──→ Signal Router ──→ Workflow Orchestrator (Goroutine per user)
                                          │
                                    ┌─────┴─────┐
                                    ▼            │
                              Grace Period       │
                                    │            │
                                    ▼            │
                           Conversion Check      │
                              ╱         ╲        │
                         Converted    Not Conv.  │
                            │            │       │
                          Exit     MCP Tool Call │
                                    │            │
                              ┌─────┴─────┐     │
                              ▼           ▼     │
                        get-brand    generate   │
                         -voice       -email    │
                              └─────┬─────┘     │
                                    ▼           │
                             Slack Webhook      │
                                    │           │
                                    └───────────┘
```

## Quick Start

```bash
# Clone and build
cd intent-signal-orchestrator
go build -o intent-signal-orchestrator .

# Run with default config (5s grace period, stdout delivery)
GRACE_PERIOD_SECONDS=5 ./intent-signal-orchestrator

# Or with Slack webhook
SLACK_WEBHOOK_URL=https://hooks.slack.com/services/... GRACE_PERIOD_SECONDS=10 ./intent-signal-orchestrator
```

## API Reference

### Health Check
```bash
GET /health
```
```json
{"status": "ok", "message": "Intent-Signal Orchestrator is running"}
```

### Ingest Intent Event
```bash
POST /api/v1/events
Content-Type: application/json

{
  "event_id": "evt-001",
  "user_id": "user-42",
  "email": "lokesh@example.com",
  "signal": "pricing_page_visit",
  "metadata": {"page": "/pricing", "duration_seconds": "45"}
}
```
**Response:** `202 Accepted`
```json
{
  "status": "accepted",
  "message": "Event dispatched to workflow orchestrator",
  "data": {"event_id": "evt-001", "status": "pending"}
}
```

**Supported Signals:**
| Signal | Email Theme |
|---|---|
| `pricing_page_visit` | ROI-focused, plan comparison |
| `demo_page_view` | Personal demo invitation, social proof |
| `feature_page_view` | Power user features, capability deep-dive |
| *(any other)* | Generic re-engagement |

### Mark User as Converted
```bash
POST /api/v1/convert
Content-Type: application/json

{"user_id": "user-42"}
```
Use this to simulate a user converting during the grace period. The workflow will detect this and exit early without sending a re-engagement email.

### Check Workflow Status
```bash
GET /api/v1/status/{event_id}
```
```json
{
  "status": "ok",
  "data": {
    "event_id": "evt-001",
    "user_id": "user-42",
    "signal": "pricing_page_visit",
    "current_step": "completed",
    "started_at": "2026-05-08T22:08:10Z",
    "completed_at": "2026-05-08T22:08:16Z",
    "retries": 0
  }
}
```

**Possible Steps:** `pending` → `grace_period` → `conversion_check` → `tool_calling` → `delivery` → `completed` | `converted` | `failed`

## Testing Scenarios

### 1. Happy Path (No Conversion)
```bash
curl -X POST http://localhost:8080/api/v1/events \
  -H "Content-Type: application/json" \
  -d '{"event_id":"e1","user_id":"u1","email":"test@example.com","signal":"pricing_page_visit"}'

# Wait for grace period, then check:
curl http://localhost:8080/api/v1/status/e1
# → current_step: "completed"
```

### 2. User Converts Mid-Grace
```bash
# Ingest event
curl -X POST http://localhost:8080/api/v1/events \
  -H "Content-Type: application/json" \
  -d '{"event_id":"e2","user_id":"u2","email":"demo@example.com","signal":"demo_page_view"}'

# Quickly mark as converted
curl -X POST http://localhost:8080/api/v1/convert \
  -H "Content-Type: application/json" \
  -d '{"user_id":"u2"}'

# After grace period:
curl http://localhost:8080/api/v1/status/e2
# → current_step: "converted"
```

### 3. Duplicate Rejection
```bash
# Send same event_id twice
curl -X POST http://localhost:8080/api/v1/events \
  -H "Content-Type: application/json" \
  -d '{"event_id":"e1","user_id":"u1","email":"test@example.com","signal":"pricing_page_visit"}'
# → 409 Conflict: "duplicate event: e1"
```

## Configuration

| Variable | Default | Description |
|---|---|---|
| `PORT` | `8080` | HTTP server port |
| `GRACE_PERIOD_SECONDS` | `10` | Wait time before checking conversion |
| `SLACK_WEBHOOK_URL` | *(empty)* | Slack Incoming Webhook URL |
| `LOG_LEVEL` | `info` | Log level: debug, info, warn, error |

## Project Structure

```
├── main.go                    # Entry point, wiring, graceful shutdown
├── config/config.go           # Environment-based configuration
├── ingestion/handler.go       # HTTP API handlers
├── models/events.go           # Core data structures
├── store/conversion_store.go  # Simulated PostgreSQL (sync.Map)
├── workflow/
│   ├── orchestrator.go        # Durable workflow engine
│   └── steps.go               # Individual step functions + retry
├── tools/
│   ├── registry.go            # MCP-style tool registry
│   ├── brand_voice.go         # get-brand-voice tool
│   └── email_generator.go     # generate-personalized-email tool
└── delivery/slack.go          # Slack webhook + Block Kit formatting
```

## Concurrency Model

- **Goroutine-per-workflow**: Each event gets its own goroutine with isolated context
- **Buffered channel (100)**: Backpressure — returns 503 when full
- **sync.Map**: Thread-safe shared state (no raw maps)
- **Exponential retry**: Up to 3 retries per step with backoff
- **Panic recovery**: Per-goroutine `defer recover()` prevents cascading failures
- **Graceful shutdown**: `SIGINT`/`SIGTERM` → cancel context → wait for active workflows → exit
