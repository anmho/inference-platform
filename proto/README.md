# Proto

ConnectRPC + protobuf is the system API. Resume (`after_event_id`, `attempt_id`, `terminal`) does not fit OpenAI JSON as the system contract. An OpenAI HTTP facade is later.

| File                                                                                   | Audience                                                               |
| -------------------------------------------------------------------------------------- | ---------------------------------------------------------------------- |
| [`inference/v1/inference.proto`](inference/v1/inference.proto)                         | Public data plane: `Generate`, `StreamGenerate`, `SubscribeGeneration` |
| [`inference/internal/v1/streams.proto`](inference/internal/v1/streams.proto)           | Job and result wire on Valkey (`GenerationJob`, `GenerationResult`)    |
| [`inference/control/v1/model_control.proto`](inference/control/v1/model_control.proto) | Control plane + host agent lifecycle                                   |

Rust codegen lives in `libs/inference-streams` (`build.rs`). Go codegen is checked in under each Go service’s `gen/`.
