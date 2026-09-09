# Inference Platform — Core Design

![System architecture](diagrams/architecture.svg)

[Mermaid source](diagrams/architecture.mmd)

Admit a generation for a named model, run it to completion on an inference worker, retain the token transcript on Valkey long enough to stream or resume, and load/drain/unload that model off the token path.

Terms live in [CONTEXT.md](../CONTEXT.md). Decision records live in [docs/decisions](decisions). Component READMEs live next to the code they describe.

**This pass:** core product, one folder per service, local Makefile. **Not this pass:** Postgres, Prom/Grafana/OTel, capacity 429, GKE overlays, OpenAI HTTP facade.

**Cloud later, not a rewrite:** model endpoint is a URL; host-agent proto is the actuator; Valkey is RESP; Temporal is address + mTLS; `k8s/base` + `overlays/local` only so a future `overlays/gke` can drop in.

---

## Technology

| Piece                         | Choice                                                                  | Why                                                                                                                  |
| ----------------------------- | ----------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------- |
| Data plane + inference worker | Rust (Axum, Tokio)                                                      | Token path is latency- and allocation-sensitive                                                                      |
| Control plane + host agent    | Go                                                                      | Lifecycle is slow, retried, needs Temporal SDK maturity                                                              |
| Public + internal API         | ConnectRPC + protobuf                                                   | Resume (`after_event_id`, `attempt_id`, `terminal`) does not fit OpenAI JSON as the system API                       |
| Broker                        | Valkey 9.1 Streams (not Redis)                                          | Same RESP/Streams/Lua; BSD; published I/O-thread SET +37% vs Redis 8. See [0006](decisions/0006-valkey-not-redis.md) |
| Valkey clients                | `fred` 10 for `XADD`; `redis-rs` for blocking `XREAD*` and Lua          | A blocking read must not share the publish socket                                                                    |
| Lifecycle orchestration       | Temporal                                                                | Load/drain/unload retries and history. Not per generation                                                            |
| Local model                   | MLX on host Metal + KServe 0.18 `LLMInferenceService` + `socat` adapter | KServe wants Kubernetes; MLX wants Metal                                                                             |
| Load / no-Metal               | Synthetic engine backend                                                | Same protocol, tunable `token_delay_ms`                                                                              |
| Catalog                       | Git YAML                                                                | What can run is reviewed, not POSTed                                                                                 |
| Observability now             | Prometheus + Grafana `inference-core` + `/metrics` + `/healthz`         | OTel traces later                                                                                                    |
| Persistence now               | Valkey TTLs + leases                                                    | Postgres later                                                                                                       |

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

### Why Valkey, not Redis

The server is Valkey. The URI stays `redis://` because that is the RESP scheme; it does not pick Redis.

We did not specify this before. The Streams argument is why we have a broker. This is why the broker binary is Valkey 9.1:

| Source                                                                                                                 | Setup                                             | Figure                                                                                                                                                      |
| ---------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------- |
| [Momento 2025 bakeoff](https://www.gomomento.com/blog/valkey-turns-one-how-the-community-fork-left-redis-in-the-dust/) | `c8g.2xlarge`, 8 vCPU, 1 KB, 3 M keys, ~500 conns | Valkey 8.1.1 SET **999.8K RPS / 0.80 ms p99** vs Redis 8.0 **729.4K / 0.99 ms** (**+37%** throughput, ~19% lower p99). GET **+16%** RPS, **>60%** lower p99 |
| Same bakeoff, I/O threads                                                                                              | SET, 0 vs 6 I/O threads                           | Valkey 239K → **678K** RPS; Redis 235K → **563K**. The gap is I/O-thread scaling under load                                                                 |
| [Valkey 8.0](https://valkey.io/blog/unlock-one-million-rps/)                                                           | vs Valkey 7.2, 8 I/O threads                      | 360K → **1.19M** RPS, mean latency 1.79 ms → 0.54 ms. Reason we run 9, not 7                                                                                |

We have not run that bakeoff against our Streams + Lua mix. Some 80/20 cache benches show Redis 8 and Valkey 8.1 within ~2%. License (BSD vs Redis source-available) plus the high-concurrency I/O-thread numbers are the choice. Decision record: [0006](decisions/0006-valkey-not-redis.md).

### Why Lua

Quota is three counters and a reservation hash. Lease renew is “still my key, then `PEXPIRE`.” Those are read-check-write on several keys. Lua (`EVAL`) runs that on the Valkey thread as one atomic script.

Without it, two frontends `GET` remaining=1 and both `INCR`. That is the same bug as in-process quota, just over the network. `MULTI`/`EXEC` cannot branch on the reads; `WATCH` retries. Lua is one RTT and no TOCTOU.

`reserve_quota` / `reconcile_quota` / `cancel_quota` and lease heartbeat in `libs/inference-streams` are those scripts. The in-memory limiter crate is the unit-test double, not shared truth.

Rejected:

- Temporal per request — couples live tokens to Temporal
- Valkey Pub/Sub — cannot replay or survive disconnect
- Consumer groups on results — subscribers steal tokens
- `redis-rs` or `fred` alone — cannot both auto-pipeline publishes and block on reads
- RDMA — experimental, not on Mac/Compose
- OpenAI HTTP as the system API — cannot express resume
- Redis as the broker — license + weaker published I/O-thread numbers; same API, so no product reason
- Client-side GET-then-INCR quota — two frontends oversell the minute
- In-process quota only — two frontends double the rate
- Host agent as a shell — catalogued IDs and owned PIDs only
- LMCache / GPU placement / credit scheduling in v1 — hide whether replay/reclaim work

---

## Architecture

The system diagram is at the top of this file. Repo layout:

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
  models/                     # git catalog
  k8s/base + k8s/overlays/local
  scripts/  Makefile  docker-compose.yml  config/
```

Valkey is the broker, not a model cache. Temporal never sees a generation. The host agent never sees a token.

---

## Core flows

### 1. Begin a generation and run it to completion

![Begin and complete a generation](diagrams/generate.svg)

[Mermaid source](diagrams/generate.mmd)

1. Client calls `Generate` or `StreamGenerate` on the data plane.
2. Data plane: API key → budget (`StrictReject`) → quota reserve → `request_id` → `XADD` a `GenerationJob`.
3. Inference worker: `XREADGROUP`, take lease, call the model runtime, `XADD` events, reconcile quota, `XACK`.
4. `Generate` collects until `terminal`. `StreamGenerate` `XREAD`s from `0-0` live. Disconnect does not cancel the worker.
5. If the worker dies, `XAUTOCLAIM` + lease expiry gives the job to another worker with a new `attempt_id`.

### 2. Resume

This is not a cache read. The data plane opens the Result Stream.

![Resume a generation](diagrams/resume.svg)

[Mermaid source](diagrams/resume.mmd)

- First client: `StreamGenerate` publishes the job, then reads the Result Stream.
- Reconnect: `SubscribeGeneration(request_id, after_event_id?)`. Cursor `0-0` replays; a Stream ID resumes strictly after it; then live until `terminal`.
- If the Result Stream TTL expired: generation is unknown.

The worker writes the transcript. The data plane reads or resumes the transcript.

### 3. Job ownership and reclaim

![Job ownership and reclaim](diagrams/reclaim.svg)

[Mermaid source](diagrams/reclaim.mmd)

Consumer groups are for jobs only. Result subscribers never ACK and never share a group.

### 4. Model lifecycle (off the token path)

![Model lifecycle](diagrams/lifecycle.svg)

[Mermaid source](diagrams/lifecycle.mmd)

`LoadModel` / `DrainModel` / `UnloadModel` → Temporal → host agent ensure/drain/stop (catalogued IDs only) and KServe readiness. Temporal outage does not stop an in-flight Result Stream.

### 5. Broker drain

Per-generation cleanup, not a cluster flush.

When the stream is **done**:

- Inference worker `XACK`s the job
- Quota reservation is reconciled or cancelled
- Result Stream gets a 10-minute TTL (refreshed only while active)

When a subscriber **unsubscribes**: drop that client’s `XREAD` cursor. Do not cancel generation. Do not delete the Result Stream. The transcript stays readable until terminal TTL.

---

## Budget and quota

Two different checks, in order.

![Budget and quota](diagrams/budget-quota.svg)

[Mermaid source](diagrams/budget-quota.mmd)

**Budget** (in-process, data plane): `ApproxTokenCounter` (`max(words, ceil(chars/4))`). Serving policy is `StrictReject` — if `prompt_tokens + requested_max_tokens > context_limit`, reject before publish. Frontend numbers are admission estimates. The inference worker’s final usage on the terminal event is authoritative.

**Quota** (Valkey Lua, shared): per-API-key minute buckets for requests, prompt tokens, reserved generated tokens. `reserve_quota` on admit; `reconcile_quota` refunds `reserved - actual` at completion; `cancel_quota` on failure. Lua is required so two frontends cannot both pass a `GET` and both `INCR` the same minute. The in-memory limiter crate is the unit-test double, not multi-replica truth. See [0006](decisions/0006-valkey-not-redis.md).

Budget answers “can this prompt fit the model.” Quota answers “has this key used its tokens this minute.”

---

## Local topology

![Local topology](diagrams/local-topology.svg)

[Mermaid source](diagrams/local-topology.mmd)

`make compose-up` is the thinner loop: data plane + inference worker + Valkey only. No KServe, no Temporal, no host agent. Point `MODEL_ENDPOINT` at host MLX or use `config/synthetic.yaml`.

Kustomize is the overlay layer: `k8s/base` is the two app Deployments; `overlays/local` adds in-cluster Valkey, Temporal, and control plane, and patches cluster DNS. A later `overlays/gke` can swap images and resources without a second copy of every manifest.

---

## Observability

Prometheus scrapes the data plane (`:8080/metrics`) and the inference worker (`:9091/metrics`). Grafana dashboard `inference-core` is one model at a time: health (`inference_up`), throughput, active generations / inflight jobs / live subscribers, token rate, p99, budget/quota rejects, and reclaim.

`make benchmark` drives k6 against that single configured model so the dashboard moves.

## Local run

- `make start` — Minikube, KServe, host agent, Temporal load, smoke stream, stop
- `make compose-up` — data plane + inference worker + Valkey + Prometheus + Grafana
- `make observe-up` — scrape host cargo binaries
- `make benchmark` — single-model k6 against the running frontend
- `make bench` / `make stream` / `make test` / `make valkey-test`

Default `CONFIG_FILE` is `config/local.yaml` (MLX). `config/synthetic.yaml` is the no-Metal path.

---

## Later

- Postgres request/usage ledger
- OTel traces
- Capacity 429 when the Job Stream is saturated
- Data plane resolve-via-catalog
- GKE overlays / vLLM GPU
- OpenAI HTTP facade
- Cancel-on-disconnect, LMCache, placement, credit scheduling
