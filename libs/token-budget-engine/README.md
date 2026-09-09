# `token-budget-engine`

In-process admission: does this prompt plus requested max tokens fit the model context?

Used by the data plane before publish. Not quota. Not the worker’s final tokenizer counts.

## Policy in v1

Serving uses `StrictReject`. If `prompt_tokens + requested_max_tokens > context_limit`, the request never reaches Valkey.

`TruncateOldest` and `ReserveOutputFirst` exist on the type and are not the serving path.

## Counting

`ApproxTokenCounter`: `max(words, ceil(chars/4))`, with a small chat-message overhead. Conservative CPU estimate. The inference worker’s terminal usage is authoritative.

## Test

```bash
cargo test -p token-budget-engine
```
