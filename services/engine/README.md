# Inference worker (`inference-engine`)

Claims a job, calls the model runtime, writes token events, then ACKs. It is not a Temporal worker.

Glossary: [CONTEXT.md](../../CONTEXT.md). Design: [docs/DESIGN.md](../../docs/DESIGN.md).

## Owns

- `XREADGROUP` on `inference:requests` (group `inference-engines`)
- Lease acquire / heartbeat / release
- `XAUTOCLAIM` of stale pending jobs
- OpenAI-compatible HTTP to MLX (or KServe ClusterIP) **or** the synthetic backend
- `XADD` of versioned `GenerationResult` events (`AttemptStarted`, `TokenChunk`, terminal)
- Quota reconcile / cancel
- `XACK` only after a terminal write

A reclaimed job gets a new `attempt_id`. Clients resume by Stream ID, not by attempt.

## Does not own

- Admission, budget, or API keys
- Result-stream consumer groups (subscribers use plain `XREAD`)
- Starting or stopping MLX

## Run

```bash
CONFIG_FILE=config/local.yaml cargo run -p inference-engine
```

No-Metal / load path:

```bash
CONFIG_FILE=config/synthetic.yaml cargo run -p inference-engine
```

`BACKEND=synthetic` and `MODEL_ENDPOINT` override the config file.
