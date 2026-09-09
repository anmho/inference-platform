# Inference Platform

Local-first LLM serving platform with a Rust data plane, a Rust inference worker, and a Go model-lifecycle control plane.

See [docs/DESIGN.md](docs/DESIGN.md) and [CONTEXT.md](CONTEXT.md) for glossary, technology choices, and why Streams instead of Pub/Sub.

```mermaid
flowchart LR
    Client["ConnectRPC client"] --> Frontend["Data plane"]
    Frontend --> Requests["Valkey Job Stream"]
    Requests --> Engine["Inference worker"]
    Engine --> KServe["KServe LLMInferenceService"]
    KServe --> Adapter["Kubernetes MLX adapter"]
    Adapter --> MLX["Host MLX on Apple Metal"]
    Engine --> Results["Valkey Result Stream"]
    Results --> Frontend
    Control["Control plane"] --> Temporal["Temporal lifecycle"]
    Temporal --> KServe
    Temporal --> Agent["Host agent"]
    Agent --> MLX
```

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
make bench
make valkey-test
make test
make compose-up
```

Default config is `config/local.yaml` (MLX). Use `config/synthetic.yaml` when Metal is not available.

GKE overlays are omitted on purpose. Cloud is a later overlay + URI swap, not a rewrite.
