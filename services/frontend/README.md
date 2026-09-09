# Data plane (`inference-frontend`)

The request edge. Authenticates, budgets, reserves quota, publishes a job, and reads token events. It does not call the model.

Glossary: [CONTEXT.md](../../CONTEXT.md). Design: [docs/DESIGN.md](../../docs/DESIGN.md).

## Owns

- ConnectRPC `InferenceService`: `Generate`, `StreamGenerate`, `SubscribeGeneration`
- API-key check
- In-process budget via `token-budget-engine` (`StrictReject`)
- Shared quota reserve via `inference-streams` Lua
- `XADD` of `GenerationJob` to `inference:requests`
- `XREAD` of `inference:results:{request_id}` from `0-0` or `after_event_id`

## Does not own

- Model HTTP
- Job `XACK` / lease / reclaim
- Catalog, Temporal, or host processes

Disconnect does not cancel generation. `SubscribeGeneration` is a cursor on the Result Stream, not a cache read.

## Run

```bash
CONFIG_FILE=config/local.yaml cargo run -p inference-frontend
```

Smoke / replay against a running frontend:

```bash
BASE_URL=http://127.0.0.1:8080 make stream
```

Probes: `GET /healthz`, `GET /readyz`, `GET /metrics`.
