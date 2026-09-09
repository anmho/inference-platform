# ADR 0006: Valkey, not Redis, and Lua for quota and leases

## Status

Accepted.

## Context

The token path needs one process that can hold Streams, consumer groups, TTLs, and a shared quota. Redis and Valkey both speak RESP and run the same Lua. The server still has to be chosen. Quota and lease renewals are multi-key read-check-write; two frontends must not oversell a minute bucket, and a worker must not extend a lease it does not own.

## Options

1. Redis 8 as the broker.
2. Valkey 9 as the broker, Redis-compatible clients (`redis://` URI).
3. In-process counters or `MULTI`/`EXEC` without a script.

## Decision

Run **Valkey 9.1**. Keep the URI as `redis://` because that is the RESP scheme clients understand; it does not select a Redis server.

Use **EVAL Lua** for `reserve_quota`, `reconcile_quota`, `cancel_quota`, and lease renew. Do not implement those as a client-side GET then INCR.

### Why Valkey, not Redis

Protocol and ops are the same (Streams, consumer groups, Lua). The fork is BSD-licensed after the Redis source-available change. Performance is a supporting reason, not a claim we measured on this repo.

Published I/O-thread bakeoff (Momento, 2025; AWS `c8g.2xlarge` 8 vCPU, 1 KB values, 3 M keys, ~500 connections):

|                | Valkey 8.1.1 | Redis 8.0  | Delta          |
| -------------- | ------------ | ---------- | -------------- |
| SET throughput | 999.8K RPS   | 729.4K RPS | **+37%**       |
| SET p99        | 0.80 ms      | 0.99 ms    | **~19% lower** |
| GET throughput | —            | baseline   | **+16%**       |
| GET p99        | —            | baseline   | **>60% lower** |

Same host, I/O threads off vs 6 threads (SET): Valkey 239K → 678K RPS; Redis 235K → 563K RPS. Valkey’s I/O-thread scaling is the gap that matters under many connections.

Valkey’s own 8.0 note (not vs Redis): 360K → 1.19M RPS vs Valkey 7.2 on a large Graviton box with 8 I/O threads. That is why we run Valkey 9, not 7.

We have **not** memtier’d our Streams + Lua mix against Redis 8. Some 80/20 cache benches show ~1–2% between Redis 8 and Valkey 8.1. The decision is: same API, open license, better published high-concurrency I/O-thread numbers. Revisit if a side-by-side `make valkey-test` + load on Redis 8 ever loses.

### Why Lua

`reserve_quota` reads three counters, compares three limits, increments three keys, writes a reservation hash, and sets TTLs. That must be one atomic script:

```
GET requests, prompt, generated
if any bucket would overflow → reject
else INCR / INCRBY all three + HSET reservation
```

A client `GET` then `INCR` is a race: two frontends both see remaining=1 and both admit. That is the rejected “in-process quota only — two frontends double the rate,” just moved to the network.

`MULTI`/`EXEC` without `WATCH` cannot condition the increments on the reads. `WATCH`/`MULTI` is optimistic and retries. Lua is one round trip, no TOCTOU, same on every replica that talks to this Valkey.

Lease renew is the same shape: `GET` owner == this worker, then `PEXPIRE`. Without Lua, a reclaiming worker can extend a lease it does not own.

Reconcile and cancel flip reservation status and `DECRBY` the refund once. Lua prevents a double refund if two workers finish the same `request_id`.

## Consequences

Quota truth lives in Valkey, not in `generation-quota-limiter` (test double only). Adding a second frontend does not require a new quota service. Lua scripts are CPU on the Valkey thread; keep them short (they are). Cluster-mode slot hashing of the four `reserve` keys is later — local is one replica.
