# Live Code Execution Arena

A LeetCode-style backend that accepts Go code submissions via HTTP, queues them in RabbitMQ, executes them in sandboxed Docker containers, and streams results back over WebSocket. Includes a leaderboard ranked by execution time.

## Architecture

```
Client --> API Server (Go) --> RabbitMQ [submissions queue] --> Worker Pool (Go) --> Docker Container
  ^                                                                |
  |__ WebSocket <-- API Server <-- RabbitMQ [results queue] <------'
```

- **API Server** — HTTP + WebSocket, accepts submissions, streams results
- **Worker Pool** — Separate process, consumes jobs, runs code in Docker, publishes results
- **RabbitMQ** — Decouples server and workers via two durable queues (`submissions`, `results`)
- **Docker** — Each submission runs in an isolated `golang:alpine` container with no network, CPU/memory limits, 10s timeout

## Prerequisites

- Go 1.22+
- Docker
- Docker Compose

## Quick Start

```bash
# 1. Start RabbitMQ
make docker-up

# 2. Start the API server (terminal 1)
make run-server

# 3. Start the worker pool (terminal 2)
make run-worker
```

## API

### Submit Code

```bash
curl -X POST localhost:8080/submit \
  -H 'Content-Type: application/json' \
  -d '{"username":"alice","code":"package main\nimport \"fmt\"\nfunc main(){fmt.Println(\"hello\")}"}'
```

Response:

```json
{"id": "550e8400-e29b-41d4-a716-446655440000", "status": "queued"}
```

### Get Submission

```bash
curl localhost:8080/submissions/<id>
```

### Leaderboard

```bash
curl localhost:8080/leaderboard
```

Returns completed submissions sorted by execution time (ascending).

### WebSocket — Stream Results

Connect to `ws://localhost:8080/ws/<id>` to receive real-time status updates as the submission progresses through `queued` → `running` → `completed`/`failed`/`timeout`.

```bash
websocat ws://localhost:8080/ws/<id>
```

## Configuration

All settings are configurable via environment variables:

| Variable | Default | Description |
|---|---|---|
| `SERVER_ADDR` | `:8080` | API server listen address |
| `RABBITMQ_URL` | `amqp://guest:guest@localhost:5672/` | RabbitMQ connection URL |
| `WORKER_COUNT` | `3` | Number of concurrent workers |
| `EXEC_TIMEOUT_SECONDS` | `10` | Max execution time per submission |
| `MEMORY_LIMIT_MB` | `128` | Container memory limit |
| `CPU_QUOTA` | `100000` | Container CPU quota |
| `DOCKER_IMAGE` | `golang:alpine` | Docker image for execution |

## Project Structure

```
├── cmd/
│   ├── server/main.go          # API server entry point
│   └── worker/main.go          # Worker pool entry point
├── configs/config.go           # Env-based configuration
├── internal/
│   ├── models/models.go        # Shared types and status constants
│   ├── broker/rabbitmq.go      # RabbitMQ connect, declare, publish, consume
│   ├── store/store.go          # In-memory store with sync.RWMutex
│   ├── api/
│   │   ├── handler.go          # HTTP handlers (submit, leaderboard, get submission)
│   │   └── websocket.go        # WebSocket hub + results router
│   ├── worker/worker.go        # Worker consume loop
│   └── sandbox/docker.go       # Docker container lifecycle
├── docker-compose.yml          # RabbitMQ service
└── Makefile                    # Build and run targets
```

## Security

- Containers run with `NetworkMode: "none"` — no network access
- CPU and memory limits enforced per container
- Code is bind-mounted read-only
- Stdout/stderr capped at 64KB to prevent memory exhaustion
- 10s execution timeout kills runaway processes
