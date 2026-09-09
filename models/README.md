# Model catalog

Git YAML is the source of truth for what may run. The control plane and host agent load this glob. You do not POST a model into existence.

[`smollm2-local.yaml`](smollm2-local.yaml) declares:

- KServe `LLMInferenceServiceConfig` + `LLMInferenceService`
- Local runtime `mlx-community/SmolLM2-135M-Instruct`
- Cloud runtime identity `HuggingFaceTB/SmolLM2-135M-Instruct` (later vLLM)
- `socat` adapter to `host.minikube.internal:18000`
- Storage initializer **off** — weights stay on the Mac

The host agent starts only catalogued IDs. KServe readiness is a ClusterIP `/health` probe from Temporal after `EnsureModel`.
