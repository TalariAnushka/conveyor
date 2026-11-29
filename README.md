# Conveyor

A distributed background-job queue in Go: stateless API nodes, a Redis broker, and horizontally scaled workers with **at-least-once delivery, leases + heartbeats, fencing tokens, retries with exponential backoff, a dead-letter queue, idempotent enqueue, and leader-elected reaping**.

Zero third-party Go dependencies — including a small hand-written Redis (RESP2) client and a Prometheus text exporter.

**Live demo: [CONVEYOR_URL](CONVEYOR_URL)** (dashboard on the live cluster: enqueue jobs, watch retries and the dead-letter queue) · [2-minute video](VIDEO_URL)

![Conveyor dashboard](docs/dashboard.png)

```
                  ┌────────────────────┐
 internet ──443──▶│ Caddy (TLS)        │  per-IP rate limits in nginx; writes need a token
                  └─────────┬──────────┘  except public demo job types
                            ▼
            ┌──────────┐      ┌───────────────┐
 clients ──▶│  nginx   │──┬──▶│ API replica 1 │──┐
            └──────────┘  └──▶│ API replica 2 │──┤       ┌───────────────────────────┐
                              └───────────────┘  ├──────▶│ Redis                     │
                                                 │       │  scheduled zset (run_at)  │
            ┌──────────────────────────┐         │       │  inflight zset (lease)    │
            │ worker 1  (reaper leader)│◀────────┤       │  dead zset (DLQ)          │
            │ worker 2                 │◀────────┤       │  job hashes, fence counter│
            │ worker N                 │◀────────┘       └───────────────────────────┘
            └──────────────────────────┘
```

## Quick start

```bash
docker compose up --build -d          # redis, 2 APIs behind nginx, 3 workers, prometheus
curl -XPOST localhost:8080/v1/jobs -d '{"type":"echo","payload":{"hi":1}}'
curl localhost:8080/v1/jobs/<id>
curl localhost:8080/v1/queues
./scripts/chaos.sh                     # kill a worker mid-job; every job still completes
go run ./cmd/loadgen -n 10000 -c 50    # throughput + latency
```

Without Docker: `redis-server &`, then `go run ./cmd/api` and `go run ./cmd/worker` (run several).

## How it works

| Concern | Mechanism |
| --- | --- |
| No double-dispatch | Each dequeue is one Lua script: pop the oldest due job, bump `attempts`, take a fencing token, add to `inflight` |
| Worker crash | Lease (visibility timeout) expires → reaper requeues the job |
| Long jobs | Worker heartbeats every VT/3 to extend its lease |
| Stale / zombie worker | Monotonic fencing token on every lease; ack/nack/heartbeat with an old token is rejected |
| Transient failures | Exponential backoff with ±20% jitter, capped |
| Poison messages | Dead-letter queue after `max_attempts`; `POST /v1/jobs/{id}/retry` to replay |
| Duplicate client requests | `Idempotency-Key` header → `SET NX` maps key to the first job id for 24h |
| One reaper at a time | Lease-based leader election (`SET NX PX` + compare-and-renew) |
| Deploys | SIGTERM → stop fetching, finish running jobs, exit; leftovers are reclaimed |
| Live stats | Per-queue counters (`enqueued`, `succeeded`, `retried`, `reclaimed`, `dead`) are incremented inside the same Lua scripts as the state changes, so they are exact, not sampled |
| Public demo safety | `ADMIN_TOKEN` gates every write except allow-listed job types and queues; public jobs have capped attempts, delays and batch sizes; nginx limits each IP to 2 writes/s |

Delivery is **at-least-once**: a worker can finish a side effect and crash before its ack lands, so handlers must be idempotent.

## API

| Method | Path | |
| --- | --- | --- |
| POST | `/v1/jobs` | `{queue, type, payload, max_attempts, delay_seconds}` + optional `Idempotency-Key` → 202 |
| GET | `/v1/jobs/{id}` | job status, attempts, last error, result |
| POST | `/v1/jobs/batch` | `{"jobs": [...]}`, up to 500 (100 without the admin token); all validated before any is stored → 202 with ids |
| POST | `/v1/jobs/{id}/retry` | replay a dead job (admin token) |
| GET | `/v1/queues` | ready / delayed / inflight / dead and running totals per queue |
| GET | `/v1/queues/{queue}/dead` | list the DLQ |
| GET | `/healthz`, `/metrics` | health, Prometheus |
| GET | `/` | live dashboard |

With `ADMIN_TOKEN` set, writes need `Authorization: Bearer <token>` unless the job's type is in `PUBLIC_TYPES` and its queue in `PUBLIC_QUEUES`. Reads are always open. Without `ADMIN_TOKEN` (local development) everything is open.

Built-in job types: `echo`, `sleep` (`{"ms":500}`, capped at 60 s), `flaky` (`{"fail_rate":0.5}`), `llm.summarize` (`{"text":"..."}`, uses Groq if `GROQ_API_KEY` is set, otherwise a stub).

## Configuration (env)

`REDIS_ADDR` (localhost:6379) · `VISIBILITY_TIMEOUT` (30s) · `BACKOFF_BASE` (1s) · `BACKOFF_MAX` (5m) · `QUEUES` (default) · `CONCURRENCY` (8) · `JOB_TIMEOUT` (5m) · `SHUTDOWN_TIMEOUT` (30s) · `LEADER_TTL` (10s) · `ADDR` (:8080) · `METRICS_ADDR` (:9090) · `LOG_LEVEL` · `ADMIN_TOKEN` (none: open) · `PUBLIC_TYPES` (echo,sleep,flaky) · `PUBLIC_QUEUES` (default,demo)

## Tests

```bash
redis-server --port 6390 --daemonize yes
REDIS_TEST_ADDR=localhost:6390 go test -race ./...
```

27 tests cover concurrent dequeue (300 jobs × 25 goroutines, zero duplicates), fencing against stale workers, lease expiry, heartbeats on long jobs, backoff and DLQ, leader failover, crash recovery, graceful shutdown, idempotency, exact per-queue counters, the public access policy, batch enqueue and the HTTP API.

## Layout

```
cmd/api        stateless HTTP node
cmd/worker     job executor + reaper candidate
cmd/loadgen    load generator
internal/broker    state machine (Lua scripts in broker/lua)
internal/worker    pool, heartbeats, ack/nack, reaper loop
internal/leader    lease-based leader election
internal/redisx    RESP2 client with EVALSHA
internal/metrics   Prometheus text exporter
internal/api       HTTP handlers, access policy, dashboard (embedded HTML)
internal/handlers  built-in job types
```

## Roadmap

Priorities and fair scheduling · cron / recurring jobs · job dependencies (DAGs) · Redis Sentinel failover · rate limits per queue · Raft-based broker to drop the Redis dependency.

## Results (laptop, Docker Compose: nginx + 2 API + 3 workers + Redis)

| Test | Result |
| --- | --- |
| Load: 10,000 jobs, 50 concurrent clients | 1,655 jobs/s accepted, p50 29 ms, p95 44 ms, p99 58 ms, drained in 6.05 s, 0 failed |
| Crash: killed the busiest worker while it held 15 in-flight 20 s jobs | 30/30 jobs succeeded; all 15 interrupted jobs recovered on attempt 2 |

## Results (2 vCPU dev container, native binaries: nginx + 2 API + 3 workers × 16 + Redis)

<!-- BENCHMARK_ENV: replace with the server's results from portfolio-infra/scripts/benchmark.sh -->

| Test | Result |
| --- | --- |
| Load: 10,000 echo jobs, 10 concurrent clients | 2,259 jobs/s accepted, p50 3.5 ms, p95 10.2 ms, p99 16.4 ms, drained in 4.43 s, 0 failed |
| Load: 10,000 echo jobs, 50 concurrent clients | 2,756 jobs/s accepted, p50 16.9 ms, p95 30.6 ms, p99 40.4 ms, drained in 3.85 s, 0 failed |
| Batch: 40 × 500-job batches, concurrent | 6,261 jobs/s accepted, 4,924 jobs/s end-to-end, 40,000/40,000 succeeded |
| Crash: `kill -9` one of 3 workers holding 16 of 48 in-flight 4 s jobs | 60/60 jobs succeeded; the 16 interrupted jobs were reclaimed and finished on attempt 2, within 20 s |
| Public limits through Caddy: 30 quick enqueues from one IP | 10 accepted (burst), 20 rejected with `429`; a paid job type without the token gets `403` |
