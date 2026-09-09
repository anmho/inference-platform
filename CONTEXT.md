# Inference Platform

Admit a generation for a named model, run it to completion on an inference worker, retain the token transcript on Valkey long enough to stream or resume, and load/drain/unload that model off the token path.

## Language

**Data plane**:
The request edge that authenticates, budgets, reserves quota, publishes a job, and reads token events.
_Avoid_: Gateway, frontdoor, API gateway

**Inference worker**:
The process that claims a job, calls the model runtime, writes token events, then ACKs.
_Avoid_: Worker (alone), Temporal worker, generation-worker

**Control plane**:
The service that owns the model catalog and start/stop lifecycle. It runs the ConnectRPC API and the Temporal lifecycle worker together.
_Avoid_: Scheduler, orchestrator

**Host agent**:
The only process allowed to spawn or kill MLX on the Metal host.
_Avoid_: Sidecar, node agent, shell

**Broker**:
Valkey. Holds the Job Stream, Result Streams, leases, and quota keys.
_Avoid_: Redis (the server is Valkey; the URI is still `redis://`), Kafka, queue

**Job Stream**:
`inference:requests`. Consumer group `inference-engines`. One owner per job.
_Avoid_: Queue, topic

**Result Stream**:
`inference:results:{request_id}`. Append-only token transcript. Independent `XREAD` cursors. Nobody ACKs a token.
_Avoid_: Cache, session cache, KV cache

**Cursor**:
A Valkey Stream ID. Missing starts at `0-0`. `after_event_id` means strictly after.
_Avoid_: Offset, page token, cache key

**Lease**:
Timed job ownership so a dead inference worker can be reclaimed.
_Avoid_: Lock

**Budget**:
CPU-side estimate that prompt plus requested max tokens fits the model context.
_Avoid_: Quota

**Quota**:
Per-API-key minute limits in Valkey Lua. Reserved on admit, reconciled at terminal.
_Avoid_: Budget, rate limit

**Drain (model)**:
Stop new work on a model, finish in-flight, then the host agent may stop the process.
_Avoid_: Using drain for Valkey cleanup

**Broker drain**:
Per-generation Valkey cleanup when the stream is done (`XACK`, quota settle, Result Stream TTL). Unsubscribe only drops the client cursor; the transcript stays readable.
_Avoid_: Flush Redis, empty the cluster

**Cache key**:
Hash of model plus prompt prefix recorded on the job for future routing. V1 does not look it up.
_Avoid_: Calling SubscribeGeneration a cache read

**Model runtime**:
What the inference worker HTTP-calls (host MLX behind KServe, or synthetic).

**Dashboard**:
Grafana `inference-core`. Health, RPC throughput, active generations, token rate. One configured model at a time.
_Avoid_: Multi-model comparison, traces

**Benchmark**:
`make benchmark`. k6 against that single model so the dashboard moves.
_Avoid_: Saturating every model at once
