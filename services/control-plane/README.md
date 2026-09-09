# Control plane

Owns the git model catalog and start/stop lifecycle. Runs the ConnectRPC API and the Temporal lifecycle worker in one process. Off the token path.

Glossary: [CONTEXT.md](../../CONTEXT.md). Design: [docs/DESIGN.md](../../docs/DESIGN.md). Catalog: [models/](../../models).

## Owns

- `ModelControlService`: `ListModels`, `GetModel`, `ResolveModel`, `LoadModel`, `DrainModel`, `UnloadModel`
- Loading `LLMInferenceServiceConfig` YAML from the catalog glob
- Temporal workflows: load (ensure host model + wait KServe ready), drain, unload (drain then stop)
- Workflow IDs derived from operation + model ID so retries are not a second load

## Does not own

- Per-generation work
- Spawning MLX (that is the host agent)
- Token Streams

A Temporal outage does not stop an in-flight Result Stream.

## Run

```bash
CONFIG_FILE=config/control-plane.local.yaml go run ./cmd/model-control-plane
```

From repo root, `make start` brings Temporal up in the local overlay and drives load through this service.

```bash
cd services/control-plane && go test ./...
```
