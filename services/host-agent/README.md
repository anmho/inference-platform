# Host agent

The only process allowed to spawn or kill MLX on the Metal host. It is not a sidecar, node agent, or remote shell.

Glossary: [CONTEXT.md](../../CONTEXT.md). Design: [docs/DESIGN.md](../../docs/DESIGN.md). Decision: [0004](../../docs/decisions/0004-local-kserve-mlx.md).

## Owns

- `MlxHostAgentService`: `EnsureModel`, `GetModelStatus`, `DrainModel`, `StopModel`
- Starting `mlx_lm.server` for catalogued model IDs only, with fixed launch settings
- Tracking child PIDs; stopping only processes it started
- Rejecting an occupied port it does not own
- Token-gated ConnectRPC (`Authorize`)

KServe’s `socat` adapter forwards the cluster ClusterIP to `host.minikube.internal:18000`. Weights stay on the Mac; the storage initializer is off.

## Does not own

- Catalog edits (git YAML)
- Temporal retries
- Inference tokens

## Run

```bash
CONFIG_FILE=config/host-agent.local.yaml go run ./cmd/mlx-host-agent
```

`make start` / `make stop` start and tear down the agent as part of the local demo.

```bash
cd services/host-agent && go test ./...
```
