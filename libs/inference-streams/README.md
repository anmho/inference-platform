# `inference-streams`

Valkey Streams client used by the data plane and the inference worker. Owns keys, wire protobuf, leases, result cursors, and Lua quota.

Decision: [0001](../../docs/decisions/0001-replayable-valkey-streams.md), [0002](../../docs/decisions/0002-rust-valkey-client.md).

## Keys

| Key                              | Role                                                            |
| -------------------------------- | --------------------------------------------------------------- |
| `inference:requests`             | Job Stream. Consumer group `inference-engines`                  |
| `inference:results:{request_id}` | Result Stream. Independent `XREAD` cursors. Nobody ACKs a token |
| `inference:status:{request_id}`  | Generation state                                                |
| `inference:lease:{request_id}`   | Timed job ownership                                             |

## Client split

- `fred` 10: cloneable, auto-pipelined `XADD`
- `redis-rs`: blocking `XREAD` / `XREADGROUP` / `XAUTOCLAIM`, plus Lua

A blocking read must not share the publish socket.

## Quota

Shared truth is Lua (`reserve` / `reconcile` / `cancel`) keyed by API key and minute. The script reads three counters, rejects if any minute bucket would overflow, then increments and writes the reservation hash in one `EVAL`. A client `GET` then `INCR` races when two frontends admit. `libs/generation-quota-limiter` is the in-memory test double, not this crate.

The server is Valkey 9, not Redis. Same RESP. Why: [docs/decisions/0006-valkey-not-redis.md](../../docs/decisions/0006-valkey-not-redis.md).

## Test

```bash
make valkey-test
```

That boots an ephemeral Valkey 9.1 and runs `libs/inference-streams/tests/valkey.rs`.
