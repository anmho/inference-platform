# Inference Platform — Core Design

Admit a generation for a named model, run it to completion on an inference worker, retain the token transcript on Valkey long enough to stream or resume, and load/drain/unload that model off the token path.

Terms live in [CONTEXT.md](../CONTEXT.md). Decision records live in [docs/decisions](decisions).

**This pass:** core product, one folder per service, local Makefile. **Not this pass:** Postgres, Prom/Grafana/OTel, capacity 429, GKE overlays, OpenAI HTTP facade.

**Cloud later, not a rewrite:** model endpoint is a URL; host-agent proto is the actuator; Valkey is RESP; Temporal is address + mTLS; `k8s/base` + `overlays/local` only so a future `overlays/gke` can drop in.

---

## Technology

| Piece | Choice | Why |
| --- | --- | --- |
| Data plane + inference worker | Rust (Axum, Tokio) | Token path is latency- and allocation-sensitive |
| Control plane + host agent | Go | Lifecycle is slow, retried, needs Temporal SDK maturity |
| Public + internal API | ConnectRPC + protobuf | Resume (`after_event_id`, `attempt_id`, `terminal`) does not fit OpenAI JSON as the system API |
| Broker | Valkey 9 Streams | Consumer groups + independent cursors + Lua in one laptop process |
| Valkey clients | `fred` 10 for `XADD`; `redis-rs` for blocking `XREAD*` and Lua | A blocking read must not share the publish socket |
| Lifecycle orchestration | Temporal | Load/drain/unload retries and history. Not per generation |
| Local model | MLX on host Metal + KServe 0.18 `LLMInferenceService` + `socat` adapter | KServe wants Kubernetes; MLX wants Metal |
| Load / no-Metal | Synthetic engine backend | Same protocol, tunable `token_delay_ms` |
| Catalog | Git YAML | What can run is reviewed, not POSTed |
| Observability now | `tracing` + `/healthz` + `/readyz` | Prom/OTel later |
| Persistence now | Valkey TTLs + leases | Postgres later |

### Why Streams, not Pub/Sub, not in-process SSE

The usual token-streaming advice is correct for a different product:

```text
live ephemeral tokens, same request lifetime
→ Pub/Sub  (or no broker: worker == API == SSE)

durable job + resume from chunk 438 + worker ≠ API
→ Streams
```

Pub/Sub is appropriate when tokens are purely live and lossy delivery is acceptable. We use Redis Streams (Valkey) because generation is decoupled from the client connection: the worker must continue generating through disconnects, and clients need to resume without losing chunks. Streams gives us persistence, ordering, and replay by offset.

Resume is `XREAD` after the last Stream ID the client saw. The worker `XADD`s to `inference:results:{request_id}` whether or not anyone is subscribed. Pub/Sub would drop those chunks.

**Nuance:** consumer groups are for **jobs** — many inference workers dividing work, each message processed once (`XREADGROUP` / `XACK` / `XAUTOCLAIM`). They are **not** for the client token stream. Token delivery is a plain Stream + `XREAD` from the last-seen ID. A consumer group on results would make subscribers compete and steal chunks.

If we only needed live SSE from one process, we would not have a broker. We have a worker and a resume button, so we have Streams. We still do not ACK tokens, and we do not put clients in a consumer group.

Rejected:

- Temporal per request — couples live tokens to Temporal
- Valkey Pub/Sub — cannot replay or survive disconnect
- Consumer groups on results — subscribers steal tokens
- `redis-rs` or `fred` alone — cannot both auto-pipeline publishes and block on reads
- RDMA — experimental, not on Mac/Compose
- OpenAI HTTP as the system API — cannot express resume
- In-process quota only — two frontends double the rate
- Host agent as a shell — catalogued IDs and owned PIDs only
- LMCache / GPU placement / credit scheduling in v1 — hide whether replay/reclaim work

---

## Architecture

```mermaid
flowchart LR
    Client["ConnectRPC client"] --> FE["Data plane frontend"]
    FE -->|"admit budget quota XADD job"| Jobs["Job Stream"]
    Jobs -->|"XREADGROUP lease"| Eng["Inference worker"]
    Eng --> Runtime["MLX via KServe or synthetic"]
    Eng -->|"XADD events"| Results["Result Stream"]
    FE -->|"XREAD cursor replay or live"| Results
    CP["Control plane API plus Temporal"] --> Temporal["Temporal lifecycle"]
    Temporal --> Agent["Host agent"]
    Temporal --> KServe["KServe LLMInferenceService"]
    Agent --> MLX["Host MLX"]
    Catalog["Git model catalog"] --> CP
```

```text
inference-platform/
  services/frontend/          # data plane
  services/engine/            # inference worker
  services/control-plane/     # API + Temporal lifecycle worker
  services/host-agent/        # MLX process owner
  libs/inference-streams/
  libs/token-budget-engine/
  libs/generation-quota-limiter/
  proto/
  k8s/base + k8s/overlays/local
  scripts/  Makefile  docker-compose.yml  config/  models/
```

---

## Core flows

### 1. Begin a generation and run it to completion

1. Client calls `Generate` or `StreamGenerate` on the data plane.
2. Data plane: API key → budget (`StrictReject`) → quota reserve → `request_id` → `XADD` a `GenerationJob`.
3. Inference worker: `XREADGROUP`, take lease, call the model runtime, `XADD` events, reconcile quota, `XACK`.
4. `Generate` collects until `terminal`. `StreamGenerate` `XREAD`s from `0-0` live. Disconnect does not cancel the worker.
5. If the worker dies, `XAUTOCLAIM` + lease expiry gives the job to another worker with a new `attempt_id`.

### 2. Resume

This is not a cache read. The data plane opens the Result Stream.

- First client: `StreamGenerate` publishes the job, then reads the Result Stream.
- Reconnect: `SubscribeGeneration(request_id, after_event_id?)`. Cursor `0-0` replays; a Stream ID resumes strictly after it; then live until `terminal`.
- If the Result Stream TTL expired: generation is unknown.

The worker writes the transcript. The data plane reads or resumes the transcript. Valkey is the broker, not a model cache.

### 3. Model lifecycle (off the token path)

`LoadModel` / `DrainModel` / `UnloadModel` → Temporal → host agent ensure/drain/stop (catalogued IDs only) and KServe readiness. Temporal outage does not stop an in-flight Result Stream.

### 4. Broker drain

Per-generation cleanup, not a cluster flush.

When the stream is **done**:

- Inference worker `XACK`s the job
- Quota reservation is reconciled or cancelled
- Result Stream gets a 10-minute TTL (refreshed only while active)

When a subscriber **unsubscribes**: drop that client’s `XREAD` cursor. Do not cancel generation. Do not delete the Result Stream. The transcript stays readable until terminal TTL.

---

## Budget and quota

Two different checks, in order.

**Budget** (in-process, data plane): `ApproxTokenCounter` (`max(words, ceil(chars/4))`). Serving policy is `StrictReject` — if `prompt_tokens + requested_max_tokens > context_limit`, reject before publish. Frontend numbers are admission estimates. The inference worker’s final usage on the terminal event is authoritative.

**Quota** (Valkey Lua, shared): per-API-key minute buckets for requests, prompt tokens, reserved generated tokens. `reserve_quota` on admit; `reconcile_quota` refunds `reserved - actual` at completion; `cancel_quota` on failure. The in-memory limiter crate is the unit-test double, not multi-replica truth.

Budget answers “can this prompt fit the model.” Quota answers “has this key used its tokens this minute.”

---

## Local run

- `make start` — Minikube, KServe, host agent, Temporal load, smoke stream, stop
- `make compose-up` — data plane + inference worker + Valkey
- `make bench` / `make stream` / `make test` / `make valkey-test`

Default `CONFIG_FILE` is `config/local.yaml` (MLX). `config/synthetic.yaml` is the no-Metal path.

---

## Later

- Postgres request/usage ledger
- Prometheus / Grafana / OTel
- Capacity 429 when the Job Stream is saturated
- Data plane resolve-via-catalog
- GKE overlays / vLLM GPU
- OpenAI HTTP facade
- Cancel-on-disconnect, LMCache, placement, credit scheduling
