# Shared Rust crates

Libraries for the token path. They are not services and they do not talk to Temporal or the host agent.

The data plane and inference worker depend on these crates. Control-plane Go code does not.

| Crate                                                  | What                                                          | Used by          |
| ------------------------------------------------------ | ------------------------------------------------------------- | ---------------- |
| [`inference-streams`](inference-streams)               | Valkey keys, wire protobuf, leases, result cursors, Lua quota | frontend, engine |
| [`token-budget-engine`](token-budget-engine)           | In-process context-fit check before publish                   | frontend         |
| [`generation-quota-limiter`](generation-quota-limiter) | In-memory per-key minute buckets                              | unit tests       |

Read the crate README before changing code. Design and diagrams: [docs/DESIGN.md](../docs/DESIGN.md).

## Which crate

Two admission checks, in order. They are not interchangeable.

1. **Budget** — can this prompt plus `max_tokens` fit the model? [`token-budget-engine`](token-budget-engine), in-process `StrictReject`.
2. **Quota** — has this API key used its tokens this minute? Production truth is Valkey Lua in [`inference-streams`](inference-streams). [`generation-quota-limiter`](generation-quota-limiter) is the test double only; two frontends cannot share it.

Need a Stream key, lease, result cursor, or `XADD` / `XREAD*`? [`inference-streams`](inference-streams). Rust protobuf codegen for the wire types also lives there (`build.rs`).

Need to load, drain, or unload a model? That is [services/](../services), not this folder.

## Test

```bash
make valkey-test
cargo test -p token-budget-engine
cargo test -p generation-quota-limiter
```

`make valkey-test` boots an ephemeral Valkey and runs the `inference-streams` integration tests. The other two crates are in-process.
