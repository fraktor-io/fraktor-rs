# API reference

English | [日本語](api-reference.ja.md)

This page lists the workspace crates, their `no_std` compatibility, and their primary public modules.

## Rustdoc

From the repository root, enable both optional actor features to include `fraktor_actor::adaptor::spawn_system` and `SpawnedActorSystem` (`tokio`) as well as `TracingLogger` (`tracing`).

```sh
cargo doc --workspace --no-deps --features fraktor-actor/tokio,fraktor-actor/tracing --open
```

## Import conventions

All workspace crates currently set `publish = false` while pre-release APIs stabilize. Import types directly from their defining crate path rather than assuming umbrella re-exports:

- Typed actors: `fraktor_actor_typed::{actor_ref, actor_system, behavior, context, stash, timer, ...}`
- Classic actors: `fraktor_actor_kernel::kernel::actor::...`
- Standard-library and Tokio adaptors: `fraktor_actor::adaptor::...`, `fraktor_actor_adaptor_std::...`, `fraktor_actor_adaptor_tokio::...`
- Streams: `fraktor_stream_kernel::kernel::{attributes, boundary, dsl, error, materializer}` and `fraktor_stream::dsl`

## Workspace crate map

### Typed actor layer

| Crate | `no_std` | Primary public modules |
| :--- | :--- | :--- |
| `fraktor-actor-typed` | Yes (`alloc`) | `actor_ref`, `actor_system`, `adapter`, `behavior`, `context`, `eventstream`, `logging`, `pattern`, `props`, `receptionist`, `routing`, `scheduler`, `stash`, `timer` |
| `fraktor-actor-typed-domain` | Yes (no Cargo dependencies, uses `alloc`) | Pure decision logic extracted from `fraktor-actor-typed` for Lean 4 verification |

### Actor core and ports

| Crate | `no_std` | Primary public modules |
| :--- | :--- | :--- |
| `fraktor-actor-port` | Yes (`alloc`) | `ExecutionHost`, `Clock`, `Transport`, `TaskSpawner`, `ThreadFactory`, `DispatcherExecutor`, `DeadlineTimer`, `dns`, `id`, `scheduler`, `supervision`, `sync` |
| `fraktor-actor-kernel` | Yes (`alloc`) | `kernel` (classic `actor`, `executor`, `message`, `actor::scheduler`, `sync`, and related modules) |
| `fraktor-actor-kernel-domain` | Yes (no Cargo dependencies, uses `alloc`) | Pure domain models and decision logic extracted from `fraktor-actor-kernel` for Lean 4 verification |

### Actor adaptors and bundle

| Crate | `std` / runtime | Role |
| :--- | :--- | :--- |
| `fraktor-actor` | Optional (`std` default, `tokio` and `tracing` optional) | Bundle crate that exposes `adaptor` and links one `ExecutionHost` (`links = "fraktor_actor_execution_host"`) |
| `fraktor-actor-adaptor-std` | `std` | Standard-library port implementations (`StdExecutionHost`, `SystemClock`, `ChannelBoundary`) |
| `fraktor-actor-adaptor-tokio` | Tokio | Tokio runtime integration (`TokioClock`, `TokioSpawner`, `TokioChannel`) |

### Stream layer

| Crate | `no_std` / runtime | Primary public modules / role |
| :--- | :--- | :--- |
| `fraktor-stream-port` | Yes (no Cargo dependencies, uses `alloc`) | Port traits connecting `fraktor-stream-kernel` to host IO and codecs |
| `fraktor-stream-typed` | Yes (`alloc`) | `actor_sink`, `actor_source`, `materializer` |
| `fraktor-stream-kernel-domain` | Yes (zero deps) | Pure value objects and decision logic extracted for Lean 4 verification |
| `fraktor-stream-kernel` | Yes (`alloc`) | `kernel` (`attributes`, `boundary`, `dsl`, `error`, `materializer`), `async_map`, `async_time` |
| `fraktor-stream-adaptor-std` | `std` | Standard-library IO adaptor implementing `fraktor-stream-port` |
| `fraktor-stream-adaptor-deflate` | `no_std` + `alloc` | Deflate codec adaptor implementing `fraktor-stream-port` |
| `fraktor-stream-adaptor-zstd` | `std` | Zstd codec adaptor implementing `fraktor-stream-port` |
| `fraktor-stream` | `std` | Stream bundle exposing `dsl` with standard adaptors wired |

### Remote layer

| Crate | `no_std` | Role |
| :--- | :--- | :--- |
| `fraktor-remote-port` | Yes (no Cargo dependencies, does not use `alloc`) | Port traits for Artery remote transport |
| `fraktor-remote-kernel-domain` | Yes (zero deps) | Pure protocol judgments extracted for Lean 4 verification |
| `fraktor-remote-kernel` | Yes (`alloc`, optional `std`) | `kernel` sans-IO Artery state machines (TCP framing, envelope header, handshake, compression) |

### Testkits

| Crate | `std` | Primary public modules |
| :--- | :--- | :--- |
| `fraktor-testkit-typed` | `std` | `actor_test_kit`, `behavior_test_kit`, `logging_test_kit`, `test_probe`, `TestKitSettings` |
| `fraktor-testkit` | `std` | `fraktorspec`, `test_kit`, `test_actor_ref`, `test_fsm_ref`, `event_filter`, `manual_scheduler`, `default_timeout`, `implicit_sender` |
| `fraktor-stream-testkit` | `std` | `testkit` (`TestSubscriber`, `TestPublisher`, `TestSink`, `GraphSourceProbe`) |

## Related pages

- [Getting started](getting-started.md)
- [Concepts](concepts.md)
- [Guides](guides.md)
- [Examples](examples.md)
