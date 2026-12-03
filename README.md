# go-taskq

A Postgres-backed distributed job queue for Go services. Producers enqueue
jobs over HTTP; workers lease them straight from Postgres with
`FOR UPDATE SKIP LOCKED`, keep their leases alive with heartbeats, and retry
failures with exponential backoff until a job succeeds or goes to the
dead-letter state. A cron scheduler enqueues periodic jobs, with leadership
held through a Postgres advisory lock, so any number of server replicas can
run without firing a schedule twice.

## Features

- **HTTP API** (`net/http` routing): enqueue with queue, kind, JSON payload,
  priority (-100..100), `run_at`, unique-key dedup and max attempts; get, list
  (filters plus cursor pagination), cancel and retry jobs; per-queue stats;
  pause and resume queues; CRUD for cron schedules. Optional bearer-token auth.
- **Postgres engine** (pgx v5): `SKIP LOCKED` dequeue in priority / `run_at`
  order, leases with heartbeats, reclaim of expired leases, retries with backoff
  and jitter, a `dead` state, bounded per-job error history, retention pruning,
  and embedded SQL migrations (up and down) applied under an advisory lock.
- **Worker library** (`pkg/worker`): register handlers by job kind, set
  concurrency per queue, graceful shutdown with a grace period, context
  cancellation when a job is cancelled or loses its lease, per-attempt timeouts,
  panic recovery, `Permanent` and `RetryAfter` error wrappers, and Prometheus
  metrics.
- **Cron**: standard 5-field specs, an optional seconds field, and descriptors
  (`@hourly`, `@every 30s`), all evaluated in UTC. Missed runs fire once. A run
  is skipped while the previous one is still active.
- **Observability**: `/metrics` on the server (HTTP, enqueue, dedup, reclaim,
  cron, and queue depth read from the DB at scrape time) and on the worker
  (outcomes, durations, in-flight jobs, panics); structured `slog` logs in JSON
  or text.

## Architecture

```
            taskqctl / pkg/client
                    │ HTTP
                    ▼
┌───────────────────────────────────┐        ┌──────────────────────────────┐
│ taskq-server (N replicas)         │        │ taskq-worker (M replicas)    │
│  internal/api     REST + auth     │        │  pkg/worker  runtime         │
│  internal/cron    leader-elected  │        │  internal/examples handlers  │
│  internal/maintenance reclaim     │        │   webhook.deliver ──────────────► fakehook / any HTTP receiver
│  internal/metrics /metrics        │        │   cpu.primes, cpu.hashchain  │
└───────────────┬───────────────────┘        └──────────────┬───────────────┘
                │        internal/store (pgx)               │
                └───────────────►  Postgres  ◄──────────────┘
                     jobs · queues · cron_schedules · schema_migrations
```

| Package | Role |
|---|---|
| `pkg/taskq` | Shared domain types: `Job`, states, requests, validation, sentinel errors |
| `pkg/worker` | Worker runtime library (usable by your own services) |
| `pkg/client` | Go client for the HTTP API |
| `pkg/backoff` | Exponential backoff with jitter |
| `internal/store` | All SQL: enqueue/dedup, dequeue, heartbeat, complete/fail, reclaim, stats, cron rows |
| `internal/db` | Pool setup, the `Querier` interface, embedded migrations and the migrator |
| `internal/api` | HTTP handlers, error mapping, auth, request metrics and logging |
| `internal/cron` | Spec parsing and the advisory-lock leader scheduler |
| `internal/maintenance` | Expired-lease reclaim and retention pruning loop |
| `internal/metrics` | Server-side Prometheus collectors |
| `internal/config`, `internal/logging` | Flags with env-var fallbacks, `slog` setup |
| `internal/examples` | Example handlers: signed webhook delivery and CPU-bound jobs |
| `internal/fakehook` | In-memory webhook receiver for dev and tests |
| `internal/cli` | `taskqctl` implementation |
| `cmd/*` | `taskq-server`, `taskq-worker`, `taskqctl`, `fakehook` |
| `test/e2e` | Builds the binaries and runs them as separate processes |

### Job lifecycle

```
enqueue ─► pending ──dequeue──► running ──success──► succeeded
              ▲                   │  │
              │   retry w/ backoff│  └─permanent error / out of attempts─► dead
              └───────────────────┘
   cancel (pending or running) ─► cancelled          retry (dead|cancelled) ─► pending
   lease expired ─► pending (or dead if out of attempts)
```

Every attempt runs under a lease identified by `(job id, worker id, attempt)`.
Complete and fail calls only apply while that lease is still current, so a
worker that stalled and lost its lease can never overwrite the result of the
attempt that replaced it. A worker that cannot heartbeat cancels its own jobs
once their lease must have expired, which stops two attempts of the same job
from running at the same time.

Unique keys dedup only while a job is `pending` or `running`, through a
partial unique index. After that job finishes, the key can be used again.

## Configuration

Every setting is a flag with an environment-variable fallback. Run
`taskq-server -h` or `taskq-worker -h` for the full list. The main ones:

| Env | Default | Used by |
|---|---|---|
| `TASKQ_DATABASE_URL` | — (required) | server, worker |
| `TASKQ_LISTEN` | `:8900` | server (API + `/metrics`) |
| `TASKQ_API_TOKEN` | empty (auth off) | server, taskqctl |
| `TASKQ_QUEUES` | `default=4,webhooks=8,cpu=2` | worker |
| `TASKQ_METRICS_LISTEN` | `:8902` | worker |
| `TASKQ_LEASE_TTL` | `30s` | worker |
| `TASKQ_WEBHOOK_SECRET` | empty | worker (signing), fakehook (verifying) |
| `TASKQ_RETENTION` | `168h` | server |
| `TASKQ_LOG_LEVEL` / `TASKQ_LOG_FORMAT` | `info` / `json` | all |
| `TASKQ_SERVER` | `http://localhost:8900` | taskqctl |

## Using the worker library

```go
w, _ := worker.New(store.New(pool), worker.Config{Queues: map[string]int{"emails": 8}})
w.RegisterFunc("email.send", func(ctx context.Context, job *worker.Job) error {
	var p struct{ To string }
	if err := job.Decode(&p); err != nil {
		return err // decode errors are permanent
	}
	if err := send(ctx, p.To); errors.Is(err, errBounced) {
		return worker.Permanent(err)
	}
	return nil
})
err := w.Run(ctx) // returns after ctx ends and running jobs drain
```

## Development

Requirements: Go 1.27.4 (pinned through the `toolchain` line in `go.mod`),
GNU make, and Docker with Compose for Postgres.

| Step | Command | External services |
|---|---|---|
| Setup | `make setup` (`go mod download` and golangci-lint v2.15.0 installed to `./bin`) | none |
| Start Postgres | `make db-up` (`docker compose up -d --wait postgres`, host port **5434**) | Docker |
| Lint | `make lint` (`./bin/golangci-lint run ./...`, config in `.golangci.yml`) | none |
| Format check | `make fmt-check` (`gofmt -l .` must print nothing) | none |
| Typecheck / vet | `make vet` (`go vet ./...`, compiles every package and test) | none |
| Unit tests | `make test-unit` (`go test -race -count=1 ./...` with `TASKQ_TEST_DATABASE_URL` unset, so DB tests skip) | none |
| Integration tests | `make test-integration` (`go test -race -count=1` on every package except e2e, with the DB URL set) | Postgres |
| E2E tests | `make test-e2e` (builds all binaries and runs server, worker, fakehook and taskqctl as processes) | Postgres |
| Build | `make build` (binaries in `./bin`) | none |
| Docker image | `make docker-build` (`docker build -t go-taskq:dev .`, multi-stage, distroless) | Docker |
| Stop Postgres | `make db-down` (also deletes the volume) | Docker |

Integration and e2e tests read `TASKQ_TEST_DATABASE_URL`. It defaults to
`postgres://taskq:taskq@localhost:5434/taskq?sslmode=disable`, which is the
compose database. Each test creates its own throwaway schema, so packages can
run in parallel against one database. Advisory-lock keys include the schema
name for the same reason. To run the whole suite, including integration and
e2e, in one command:

```sh
TASKQ_TEST_DATABASE_URL=postgres://taskq:taskq@localhost:5434/taskq?sslmode=disable go test -race ./...
```

### Running the full stack locally

```sh
make docker-build
docker compose up -d --wait          # postgres:5434, server:8900, fakehook:8901, worker metrics:8902
make build
./bin/taskqctl enqueue --queue webhooks --kind webhook.deliver \
  --payload '{"url":"http://fakehook:8901/hooks/demo?fail_rate=0.3","event":"demo","body":{"x":1}}'
./bin/taskqctl enqueue --queue cpu --kind cpu.primes --payload '{"limit":5000000}'
./bin/taskqctl cron set chain --spec '@every 10s' --queue cpu --kind cpu.hashchain --payload '{"seed":"x","rounds":100000}'
./bin/taskqctl list
./bin/taskqctl stats
curl -s localhost:8901/deliveries
```

Migrations run when the server starts (`--migrate=true`). You can also manage
them by hand: `taskq-server migrate [flags] up|down [n]|status`.

If your network intercepts TLS, `docker build` cannot reach the Go module
proxy. Pass your CA bundle as a build secret:
`docker build --secret id=ca,src=/path/to/ca.pem -t go-taskq:dev .`.
Builds without the secret are unaffected.

## License

MIT. See [LICENSE](LICENSE).
