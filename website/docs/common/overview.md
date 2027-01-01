# Overview

English | [日本語](overview.ja.md)

`fraktor-rs` is a clean-room Rust port of [Apache Pekko](https://pekko.apache.org/) v2.0.0. Its `no_std` core covers classic and typed actors, reactive streams, the Artery protocol, persistence, HOCON configuration, and edge gateway sessions.

> **Status:** `fraktor-rs` is under active development, and its APIs can still change before 1.0. The library crates have been published on [crates.io](https://crates.io/search?q=fraktor-) since `0.4.0`. The domain-only crates of the `cluster`, `cluster-sharding`, and `distributed-data` groups still set `publish = false`.

The workspace contains 53 library crates under `crates/<group>/<role>` (for example, `fraktor-actor-kernel` is in `crates/actor/kernel`). It also contains `fraktor-examples` in `examples/` and the testing support crates `fraktor-testkit-itf` and `fraktor-testkit-pbt` in `tools/`.

For the maturity of each crate group, see [Crate status matrix](crate-status-matrix.md).

## Core goals

### `no_std`-first runtime

The actor, stream, and remote kernels do not call the Rust standard library or an async runtime directly. Within the workspace, they depend only on trait boundaries in `*-port` crates, zero-dependency `*-domain` crates, and lower kernels (the stream kernel builds on the actor kernel). Beyond `core` and `alloc`, their external dependencies are small `no_std` crates such as `linkme`, `portable-atomic`, `spin`, and `critical-section`. The same kernel code compiles for standard-library hosts and for embedded targets such as `thumbv7em-none-eabihf`.

### Apache Pekko v2.0.0 compatibility

Runtime semantics follow Apache Pekko v2.0.0 (derived from Akka). Upstream test specifications are ported before implementation so that observable behavior matches Pekko by default. Where Rust or `no_std` constraints require a different design, the difference is recorded explicitly. See [Pekko Differences](pekko-differences.md) for the compatibility policy and tracking model.

### Formal verification

`fraktor-rs` pairs its Rust implementation with three verification layers:

- **Quint specifications (`.qnt`)** model actor lifecycles, supervision, stream backpressure, and remote handshakes as formal state machines.
- **Model-based testing (MBT)** replays Quint traces directly against the Rust runtime, paired with negative controls to confirm that broken transitions are caught.
- **Lean 4 proofs via Aeneas** verify pure domain models and decision functions extracted from zero-dependency `*-domain` crates.

## Workspace crate map

The workspace groups crates by subsystem and layer. See [Architecture](architecture.md) for how dependencies flow between layers.

The `Links` column leads to the page of each published crate on crates.io and to the API documentation of its latest release on docs.rs. A crate that sets `publish = false` is marked `Not published`.

### Actor subsystem

| Crate | Links | Role | Environment |
|:---|:---|:---|:---|
| `fraktor-actor-port` | [crates.io](https://crates.io/crates/fraktor-actor-port) · [docs.rs](https://docs.rs/fraktor-actor-port/latest/fraktor_actor_port/) | Port traits for execution host, clock, spawner, and logging | `no_std` |
| `fraktor-actor-domain` | [crates.io](https://crates.io/crates/fraktor-actor-domain) · [docs.rs](https://docs.rs/fraktor-actor-domain/latest/fraktor_actor_domain/) | Pure actor domain types and decision logic for Lean 4 verification | `no_std` |
| `fraktor-actor-kernel` | [crates.io](https://crates.io/crates/fraktor-actor-kernel) · [docs.rs](https://docs.rs/fraktor-actor-kernel/latest/fraktor_actor_kernel/) | Classic actor execution kernel built against `fraktor-actor-port` | `no_std` + `alloc` |
| `fraktor-actor-typed-domain` | [crates.io](https://crates.io/crates/fraktor-actor-typed-domain) · [docs.rs](https://docs.rs/fraktor-actor-typed-domain/latest/fraktor_actor_typed_domain/) | Pure typed-actor decision logic for Lean 4 verification | `no_std` |
| `fraktor-actor-typed-kernel` | [crates.io](https://crates.io/crates/fraktor-actor-typed-kernel) · [docs.rs](https://docs.rs/fraktor-actor-typed-kernel/latest/fraktor_actor_typed_kernel/) | Typed actor API (`Behavior<T>`, `Behaviors`, `ActorRef<T>`, `ActorContext`, timers, stash) | `no_std` + `alloc` |
| `fraktor-actor-adaptor-std` | [crates.io](https://crates.io/crates/fraktor-actor-adaptor-std) · [docs.rs](https://docs.rs/fraktor-actor-adaptor-std/latest/fraktor_actor_adaptor_std/) | Standard-library implementations of `fraktor-actor-port` | `std` |
| `fraktor-actor-adaptor-tokio` | [crates.io](https://crates.io/crates/fraktor-actor-adaptor-tokio) · [docs.rs](https://docs.rs/fraktor-actor-adaptor-tokio/latest/fraktor_actor_adaptor_tokio/) | Tokio implementations of `fraktor-actor-port` | `std` + Tokio |
| `fraktor-actor-adaptor-wasm` | [crates.io](https://crates.io/crates/fraktor-actor-adaptor-wasm) · [docs.rs](https://docs.rs/fraktor-actor-adaptor-wasm/latest/fraktor_actor_adaptor_wasm/) | Single-threaded WebAssembly host for a browser or Node event loop | Wasm without threads |
| `fraktor-actor-adaptor-embassy` | [crates.io](https://crates.io/crates/fraktor-actor-adaptor-embassy) · [docs.rs](https://docs.rs/fraktor-actor-adaptor-embassy/latest/fraktor_actor_adaptor_embassy/) | Embassy single-executor host for Cortex-M microcontrollers | `no_std` + `alloc` |
| `fraktor-actor` | [crates.io](https://crates.io/crates/fraktor-actor) · [docs.rs](https://docs.rs/fraktor-actor/latest/fraktor_actor/) | Public bundle that links the execution host (`std` default, optional `tokio`, `tracing`, `wasm`, and `embassy`) | Optional `std` |
| `fraktor-actor-typed` | [crates.io](https://crates.io/crates/fraktor-actor-typed) · [docs.rs](https://docs.rs/fraktor-actor-typed/latest/fraktor_actor_typed/) | Bundle for typed applications that links `fraktor-actor`, whose default runtime `ActorSystem::create` uses on `std` | Optional `std` |

### Stream subsystem

| Crate | Links | Role | Environment |
|:---|:---|:---|:---|
| `fraktor-stream-port` | [crates.io](https://crates.io/crates/fraktor-stream-port) · [docs.rs](https://docs.rs/fraktor-stream-port/latest/fraktor_stream_port/) | Port traits separating the stream kernel from codecs and host I/O | `no_std` |
| `fraktor-stream-domain` | [crates.io](https://crates.io/crates/fraktor-stream-domain) · [docs.rs](https://docs.rs/fraktor-stream-domain/latest/fraktor_stream_domain/) | Pure stream value objects and decision logic for Lean 4 verification | `no_std` |
| `fraktor-stream-kernel` | [crates.io](https://crates.io/crates/fraktor-stream-kernel) · [docs.rs](https://docs.rs/fraktor-stream-kernel/latest/fraktor_stream_kernel/) | Reactive stream execution kernel (`Source`, `Flow`, `Sink`, `Graph`, materializer) | `no_std` + `alloc` |
| `fraktor-stream-adaptor-std` | [crates.io](https://crates.io/crates/fraktor-stream-adaptor-std) · [docs.rs](https://docs.rs/fraktor-stream-adaptor-std/latest/fraktor_stream_adaptor_std/) | Standard-library implementations of `fraktor-stream-port` | `std` |
| `fraktor-stream-adaptor-tokio` | [crates.io](https://crates.io/crates/fraktor-stream-adaptor-tokio) · [docs.rs](https://docs.rs/fraktor-stream-adaptor-tokio/latest/fraktor_stream_adaptor_tokio/) | Tokio TCP stream adaptor implementing `fraktor-stream-port` | `std` + Tokio |
| `fraktor-stream-adaptor-deflate` | [crates.io](https://crates.io/crates/fraktor-stream-adaptor-deflate) · [docs.rs](https://docs.rs/fraktor-stream-adaptor-deflate/latest/fraktor_stream_adaptor_deflate/) | Deflate and gzip codec adaptor backed by `miniz_oxide` | `no_std` + `alloc` |
| `fraktor-stream-adaptor-zstd` | [crates.io](https://crates.io/crates/fraktor-stream-adaptor-zstd) · [docs.rs](https://docs.rs/fraktor-stream-adaptor-zstd/latest/fraktor_stream_adaptor_zstd/) | Zstandard codec adaptor backed by `zstd` | `std` |
| `fraktor-stream-typed-kernel` | [crates.io](https://crates.io/crates/fraktor-stream-typed-kernel) · [docs.rs](https://docs.rs/fraktor-stream-typed-kernel/latest/fraktor_stream_typed_kernel/) | Typed actor integration for streams (`ActorSource`, `ActorSink`, typed materializer, typed delivery) | `no_std` + `alloc` |
| `fraktor-stream` | [crates.io](https://crates.io/crates/fraktor-stream) · [docs.rs](https://docs.rs/fraktor-stream/latest/fraktor_stream/) | Public bundle combining the stream kernel and adaptors | `std` |
| `fraktor-stream-typed` | [crates.io](https://crates.io/crates/fraktor-stream-typed) · [docs.rs](https://docs.rs/fraktor-stream-typed/latest/fraktor_stream_typed/) | `StreamTypedBundle`: stream settings and materializers for typed actor systems | `std` |

### Remote subsystem

| Crate | Links | Role | Environment |
|:---|:---|:---|:---|
| `fraktor-remote-port` | [crates.io](https://crates.io/crates/fraktor-remote-port) · [docs.rs](https://docs.rs/fraktor-remote-port/latest/fraktor_remote_port/) | Zero-dependency sans-IO boundary traits for remoting | `no_std` |
| `fraktor-remote-domain` | [crates.io](https://crates.io/crates/fraktor-remote-domain) · [docs.rs](https://docs.rs/fraktor-remote-domain/latest/fraktor_remote_domain/) | Pure remote protocol models and decision logic for Lean 4 verification | `no_std` |
| `fraktor-remote-kernel` | [crates.io](https://crates.io/crates/fraktor-remote-kernel) · [docs.rs](https://docs.rs/fraktor-remote-kernel/latest/fraktor_remote_kernel/) | Artery-style remote protocol kernel | `no_std` + `alloc` |
| `fraktor-remote-adaptor-std` | [crates.io](https://crates.io/crates/fraktor-remote-adaptor-std) · [docs.rs](https://docs.rs/fraktor-remote-adaptor-std/latest/fraktor_remote_adaptor_std/) | TCP, clocks, timers, and flight recorders | `std` |
| `fraktor-remote-adaptor-tokio` | [crates.io](https://crates.io/crates/fraktor-remote-adaptor-tokio) · [docs.rs](https://docs.rs/fraktor-remote-adaptor-tokio/latest/fraktor_remote_adaptor_tokio/) | Async TCP, clocks, and timers | `std` + Tokio |
| `fraktor-remote` | [crates.io](https://crates.io/crates/fraktor-remote) · [docs.rs](https://docs.rs/fraktor-remote/latest/fraktor_remote/) | `StdRemoteBundle` by default, `TokioRemoteBundle` with `tokio` | `std` / Tokio |

### Persistence

| Crate | Links | Role | Environment |
|:---|:---|:---|:---|
| `fraktor-persistence-domain` | [crates.io](https://crates.io/crates/fraktor-persistence-domain) · [docs.rs](https://docs.rs/fraktor-persistence-domain/latest/fraktor_persistence_domain/) | Classic event sourcing, at-least-once delivery, query cursors, and `DurableStateRevision` | `no_std` |
| `fraktor-persistence-typed-domain` | [crates.io](https://crates.io/crates/fraktor-persistence-typed-domain) · [docs.rs](https://docs.rs/fraktor-persistence-typed-domain/latest/fraktor_persistence_typed_domain/) | Effects, retention, failure backoff, and the state-sourced effector of typed persistent behaviors | `no_std` |
| `fraktor-persistence-port` | [crates.io](https://crates.io/crates/fraktor-persistence-port) · [docs.rs](https://docs.rs/fraktor-persistence-port/latest/fraktor_persistence_port/) | Plugin contracts for journals, snapshots, durable state, and queries | `no_std` + `alloc` |
| `fraktor-persistence-kernel` | [crates.io](https://crates.io/crates/fraktor-persistence-kernel) · [docs.rs](https://docs.rs/fraktor-persistence-kernel/latest/fraktor_persistence_kernel/) | Event sourcing recovery, delivery, and durable state logic, independent of any executor | `no_std` + `alloc` |
| `fraktor-persistence-typed-kernel` | [crates.io](https://crates.io/crates/fraktor-persistence-typed-kernel) · [docs.rs](https://docs.rs/fraktor-persistence-typed-kernel/latest/fraktor_persistence_typed_kernel/) | Typed event-sourced and durable-state behaviors (`EventSourcedEffector`, `behavior`, `durable_state`, `signal`) | `no_std` + `alloc` |
| `fraktor-persistence-adaptor-std` | [crates.io](https://crates.io/crates/fraktor-persistence-adaptor-std) · [docs.rs](https://docs.rs/fraktor-persistence-adaptor-std/latest/fraktor_persistence_adaptor_std/) | Blocking I/O bridge and file-based journal, snapshot, and durable state stores | `std` |
| `fraktor-persistence-adaptor-tokio` | [crates.io](https://crates.io/crates/fraktor-persistence-adaptor-tokio) · [docs.rs](https://docs.rs/fraktor-persistence-adaptor-tokio/latest/fraktor_persistence_adaptor_tokio/) | Adaptors that run Tokio-backed journal and snapshot store plugins inside a Tokio runtime context | `std` + Tokio |
| `fraktor-persistence` | [crates.io](https://crates.io/crates/fraktor-persistence) · [docs.rs](https://docs.rs/fraktor-persistence/latest/fraktor_persistence/) | `PersistenceBundle`: file-based plugin settings by default, plus Tokio-backed plugin settings with `tokio` | `std` / Tokio |
| `fraktor-persistence-typed` | [crates.io](https://crates.io/crates/fraktor-persistence-typed) · [docs.rs](https://docs.rs/fraktor-persistence-typed/latest/fraktor_persistence_typed/) | `PersistenceTypedBundle`: wires journal and snapshot plugins for typed persistent behaviors | Optional `std` |
| `fraktor-persistence-query` | [crates.io](https://crates.io/crates/fraktor-persistence-query) · [docs.rs](https://docs.rs/fraktor-persistence-query/latest/fraktor_persistence_query/) | `PersistenceQuery`, `ReadJournal`, `DurableStateStoreQuery`, and `EventEnvelope` query APIs | `no_std` + `alloc` |

### Configuration

The `fraktor-config-*` crates are developed in [config-rs](https://github.com/fraktor-io/config-rs) and come from crates.io.

| Crate | Links | Role | Environment |
|:---|:---|:---|:---|
| `fraktor-config-port` | [crates.io](https://crates.io/crates/fraktor-config-port) · [docs.rs](https://docs.rs/fraktor-config-port/latest/fraktor_config_port/) | Port traits for include resolution (`IncludeResolver`) and environment reads (`EnvProvider`) | `no_std` + `alloc` |
| `fraktor-config-domain` | [crates.io](https://crates.io/crates/fraktor-config-domain) · [docs.rs](https://docs.rs/fraktor-config-domain/latest/fraktor_config_domain/) | Value objects and decision logic for HOCON literals, paths, includes, merges, and resolution | `no_std` |
| `fraktor-config-kernel` | [crates.io](https://crates.io/crates/fraktor-config-kernel) · [docs.rs](https://docs.rs/fraktor-config-kernel/latest/fraktor_config_kernel/) | HOCON and JSON parser, resolver, renderer, and typed path-based reads | `no_std` + `alloc` |

### Coordination and cluster domains

| Crate | Links | Role | Environment |
|:---|:---|:---|:---|
| `fraktor-coordination-domain` | [crates.io](https://crates.io/crates/fraktor-coordination-domain) · [docs.rs](https://docs.rs/fraktor-coordination-domain/latest/fraktor_coordination_domain/) | Pure lease ownership and heartbeat decision rules for Lean 4 verification | `no_std` |
| `fraktor-coordination` | [crates.io](https://crates.io/crates/fraktor-coordination) · [docs.rs](https://docs.rs/fraktor-coordination/latest/fraktor_coordination/) | `Lease` and `LeaseProvider` coordination API | `no_std` + `alloc` |
| `fraktor-cluster-domain` | Not published | Pure cluster membership and `AppVersion` domain types for Lean 4 verification | `no_std` |
| `fraktor-cluster-sharding-domain` | Not published | Pure sharding entity, coordinator, and allocation rules for Lean 4 verification | `no_std` |
| `fraktor-distributed-data-domain` | Not published | Pure CRDT (`LwwRegister`, `VersionVector`, `PruningState`, majority) models for Lean 4 verification | `no_std` |

### Edge

| Crate | Links | Role | Environment |
|:---|:---|:---|:---|
| `fraktor-edge-port` | [crates.io](https://crates.io/crates/fraktor-edge-port) · [docs.rs](https://docs.rs/fraktor-edge-port/latest/fraktor_edge_port/) | Port traits for the link, codec, clock, and timer, plus wire frame types | `no_std` + `alloc` |
| `fraktor-edge-domain` | [crates.io](https://crates.io/crates/fraktor-edge-domain) · [docs.rs](https://docs.rs/fraktor-edge-domain/latest/fraktor_edge_domain/) | Session, sequence, credit, and offline queue decisions | `no_std` |
| `fraktor-edge-kernel` | [crates.io](https://crates.io/crates/fraktor-edge-kernel) · [docs.rs](https://docs.rs/fraktor-edge-kernel/latest/fraktor_edge_kernel/) | `EdgeClientBridge` and `EdgeGatewayProxy` without I/O, plus the byte format of frames | `no_std` + `alloc` |
| `fraktor-edge-adaptor-tokio` | [crates.io](https://crates.io/crates/fraktor-edge-adaptor-tokio) · [docs.rs](https://docs.rs/fraktor-edge-adaptor-tokio/latest/fraktor_edge_adaptor_tokio/) | Tokio TCP hub and `TokioEdgeGateway` adaptor | `std` + Tokio |
| `fraktor-edge` | [crates.io](https://crates.io/crates/fraktor-edge) · [docs.rs](https://docs.rs/fraktor-edge/latest/fraktor_edge/) | Bundle that creates the `client` and `gateway` entry points from `EdgeConfig` | `no_std` |

### Testkits

| Crate | Links | Role | Environment |
|:---|:---|:---|:---|
| `fraktor-testkit` | [crates.io](https://crates.io/crates/fraktor-testkit) · [docs.rs](https://docs.rs/fraktor-testkit/latest/fraktor_testkit/) | Test actors and probes for the classic actor kernel | `std` |
| `fraktor-testkit-typed` | [crates.io](https://crates.io/crates/fraktor-testkit-typed) · [docs.rs](https://docs.rs/fraktor-testkit-typed/latest/fraktor_testkit_typed/) | `BehaviorTestKit`, `ActorTestKit`, `TestProbe`, and `LoggingTestKit` | `std` |
| `fraktor-stream-testkit` | [crates.io](https://crates.io/crates/fraktor-stream-testkit) · [docs.rs](https://docs.rs/fraktor-stream-testkit/latest/fraktor_stream_testkit/) | `TestSubscriber`, `TestPublisher`, and `TestSink` stream probes | `std` |
| `fraktor-remote-testkit` | [crates.io](https://crates.io/crates/fraktor-remote-testkit) · [docs.rs](https://docs.rs/fraktor-remote-testkit/latest/fraktor_remote_testkit/) | `FakeClock`, `FakeTimer`, and `FakeTransport` | `std` |
| `fraktor-persistence-testkit` | [crates.io](https://crates.io/crates/fraktor-persistence-testkit) · [docs.rs](https://docs.rs/fraktor-persistence-testkit/latest/fraktor_persistence_testkit/) | In-memory plugins and fault injection for persistent actor tests | `std` |
| `fraktor-persistence-tck` | [crates.io](https://crates.io/crates/fraktor-persistence-tck) · [docs.rs](https://docs.rs/fraktor-persistence-tck/latest/fraktor_persistence_tck/) | Conformance suites (TCK) for third-party persistence plugins | `std` |

## Related pages

- [Architecture](architecture.md) — Layered crate design, dependency direction, and `no_std` boundaries.
- [Pekko Differences](pekko-differences.md) — Compatibility policy, Rust adaptations, and difference tracking.
- [Glossary](glossary.md) — Core terms used across actor, stream, remote, and persistence documentation.
