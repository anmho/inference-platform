# Inference Platform

Local-first LLM serving platform with a Rust data plane, a Rust inference worker, and a Go model-lifecycle control plane.

Design and diagrams: [docs/DESIGN.md](docs/DESIGN.md). Glossary: [CONTEXT.md](CONTEXT.md). Decisions: [docs/decisions](docs/decisions).

![System architecture](docs/diagrams/architecture.svg)

[Mermaid source](docs/diagrams/architecture.mmd)

## Components

| Folder                                                         | Role                                                     |
| -------------------------------------------------------------- | -------------------------------------------------------- |
| [services/frontend](services/frontend)                         | Data plane — admit, publish job, read Result Stream      |
| [services/engine](services/engine)                             | Inference worker — claim job, call runtime, write events |
| [services/control-plane](services/control-plane)               | Catalog + Temporal load/drain/unload                     |
| [services/host-agent](services/host-agent)                     | Only process that may spawn or kill host MLX             |
| [libs/inference-streams](libs/inference-streams)               | Valkey keys, leases, cursors, Lua quota                  |
| [libs/token-budget-engine](libs/token-budget-engine)           | In-process context fit check                             |
| [libs/generation-quota-limiter](libs/generation-quota-limiter) | In-memory quota test double                              |
| [proto](proto)                                                 | Public, wire, and lifecycle contracts                    |
| [models](models)                                               | Git model catalog                                        |
| [k8s](k8s)                                                     | Base + local overlay                                     |

## Request path

- `services/frontend` authenticates, budgets tokens, reserves quota, and publishes a protobuf job.
- `services/engine` consumes jobs with `XREADGROUP`, calls an OpenAI-compatible MLX or synthetic endpoint, writes protobuf events, reconciles quota, and `XACK`s.
- Result subscribers use independent `XREAD` cursors. They never acknowledge token chunks.

Public ConnectRPC methods: `Generate`, `StreamGenerate`, `SubscribeGeneration`.

Completed Result Streams expire after 10 minutes. Client disconnection does not cancel generation.

## Control plane

Outside the token hot path: git-managed catalog, ConnectRPC load/drain/unload, Temporal lifecycle workflows only, host agent that starts catalogued model IDs and stops only PIDs it owns.

## Run

```bash
make start
make observe-up
make benchmark
make bench
make valkey-test
make test
make compose-up
```

Default config is `config/local.yaml` (MLX). Use `config/synthetic.yaml` when Metal is not available.

## Observe and benchmark

One model at a time (whatever `CONFIG_FILE` / `MODEL` names). Dashboard: health, RPC throughput, active generations, token rate, latency, admission rejects.

```bash
# host binaries + Grafana/Prometheus scraping localhost
CONFIG_FILE=./config/synthetic.yaml cargo run -q -p inference-engine
CONFIG_FILE=./config/synthetic.yaml cargo run -q -p inference-frontend --bin inference-frontend
make observe-up
CONFIG_FILE=./config/synthetic.yaml make benchmark
```

Open http://127.0.0.1:3000/d/inference-core (anonymous admin). Prometheus is :9090. Worker metrics are :9091. Frontend metrics are `GET /metrics`.

`make observe-up` uses Docker when the daemon is up, otherwise it downloads Prometheus and Grafana onto the host. `make compose-up` starts the same dashboard next to the stack.

GKE overlays are omitted on purpose. Cloud is a later overlay + URI swap, not a rewrite.
