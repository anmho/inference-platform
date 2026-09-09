# `generation-quota-limiter`

In-memory per-API-key minute buckets. Unit-test double for the Valkey Lua quota in `inference-streams`.

Two frontends cannot share this process. Production reserve/reconcile/cancel runs in Valkey.

## Checks

- Requests per minute
- Prompt tokens per minute
- Reserved generated tokens per minute

`reserve` on admit, `reconcile` refunds `reserved - actual`, `cancel` on failure.

## Test

```bash
cargo test -p generation-quota-limiter
```
