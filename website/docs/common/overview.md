# Overview

English | [日本語](overview.ja.md)

`fraktor-rs` is a clean-room Rust port of [Apache Pekko](https://pekko.apache.org/) v2.0.0. Its `no_std` core covers classic and typed actors, reactive streams, the Artery protocol, persistence, HOCON configuration, and edge gateway sessions.

> **Status:** `fraktor-rs` is under active development. Workspace crates currently set `publish = false` and are not yet published to crates.io.

The workspace contains 55 library crates under `crates/<group>/<role>` (for example, `fraktor-actor-kernel` is in `crates/actor/kernel`). It also contains `fraktor-examples` in `examples/` and the testing support crates `fraktor-testkit-itf` and `fraktor-testkit-pbt` in `tools/`.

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

### Actor subsystem

| Crate | Role | Environment |
|:---|:---|:---|
| `fraktor-actor-port` | Port traits for execution host, clock, spawner, and logging | `no_std` |
| `fraktor-actor-domain` | Pure actor domain types and decision logic for Lean 4 verification | `no_std` |
| `fraktor-actor-kernel` | Classic actor execution kernel built against `fraktor-actor-port` | `no_std` + `alloc` |
| `fraktor-actor-typed-domain` | Pure typed-actor decision logic for Lean 4 verification | `no_std` |
| `fraktor-actor-typed-kernel` | Typed actor API (`Behavior<T>`, `Behaviors`, `ActorRef<T>`, `ActorContext`, timers, stash) | `no_std` + `alloc` |
| `fraktor-actor-adaptor-std` | Standard-library implementations of `fraktor-actor-port` | `std` |
| `fraktor-actor-adaptor-tokio` | Tokio implementations of `fraktor-actor-port` | `std` + Tokio |
| `fraktor-actor-adaptor-wasm` | Single-threaded WebAssembly host for a browser or Node event loop | Wasm without threads |
| `fraktor-actor-adaptor-embassy` | Embassy single-executor host for Cortex-M microcontrollers | `no_std` + `alloc` |
| `fraktor-actor` | Public bundle that links the execution host (`std` default, optional `tokio`, `tracing`, `wasm`, and `embassy`) | Optional `std` |
| `fraktor-actor-typed` | Bundle for typed applications that links `fraktor-actor`, whose default runtime `ActorSystem::create` uses on `std` | Optional `std` |

### Stream subsystem

| Crate | Role | Environment |
|:---|:---|:---|
| `fraktor-stream-port` | Port traits separating the stream kernel from codecs and host I/O | `no_std` |
| `fraktor-stream-domain` | Pure stream value objects and decision logic for Lean 4 verification | `no_std` |
| `fraktor-stream-kernel` | Reactive stream execution kernel (`Source`, `Flow`, `Sink`, `Graph`, materializer) | `no_std` + `alloc` |
| `fraktor-stream-adaptor-std` | Standard-library implementations of `fraktor-stream-port` | `std` |
| `fraktor-stream-adaptor-tokio` | Tokio TCP stream adaptor implementing `fraktor-stream-port` | `std` + Tokio |
| `fraktor-stream-adaptor-deflate` | Deflate and gzip codec adaptor backed by `miniz_oxide` | `no_std` + `alloc` |
| `fraktor-stream-adaptor-zstd` | Zstandard codec adaptor backed by `zstd` | `std` |
| `fraktor-stream-typed-kernel` | Typed actor integration for streams (`ActorSource`, `ActorSink`, typed materializer, typed delivery) | `no_std` + `alloc` |
| `fraktor-stream` | Public bundle combining the stream kernel and adaptors | `std` |
| `fraktor-stream-typed` | `StreamTypedBundle`: stream settings and materializers for typed actor systems | `std` |

### Remote subsystem

| Crate | Role | Environment |
|:---|:---|:---|
| `fraktor-remote-port` | Zero-dependency sans-IO boundary traits for remoting | `no_std` |
| `fraktor-remote-domain` | Pure remote protocol models and decision logic for Lean 4 verification | `no_std` |
| `fraktor-remote-kernel` | Artery-style remote protocol kernel | `no_std` + `alloc` |
| `fraktor-remote-adaptor-std` | TCP, clocks, timers, and flight recorders | `std` |
| `fraktor-remote-adaptor-tokio` | Async TCP, clocks, and timers | `std` + Tokio |
| `fraktor-remote` | `StdRemoteBundle` by default, `TokioRemoteBundle` with `tokio` | `std` / Tokio |

### Persistence

| Crate | Role | Environment |
|:---|:---|:---|
| `fraktor-persistence-domain` | Classic event sourcing, at-least-once delivery, query cursors, and `DurableStateRevision` | `no_std` |
| `fraktor-persistence-typed-domain` | Effects, retention, failure backoff, and the state-sourced effector of typed persistent behaviors | `no_std` |
| `fraktor-persistence-port` | Plugin contracts for journals, snapshots, durable state, and queries | `no_std` + `alloc` |
| `fraktor-persistence-kernel` | Event sourcing recovery, delivery, and durable state logic, independent of any executor | `no_std` + `alloc` |
| `fraktor-persistence-typed-kernel` | Typed event-sourced and durable-state behaviors (`EventSourcedEffector`, `behavior`, `durable_state`, `signal`) | `no_std` + `alloc` |
| `fraktor-persistence-adaptor-std` | Blocking I/O bridge and file-based journal, snapshot, and durable state stores | `std` |
| `fraktor-persistence-adaptor-tokio` | Adaptors that run Tokio-backed journal and snapshot store plugins inside a Tokio runtime context | `std` + Tokio |
| `fraktor-persistence` | `PersistenceBundle`: file-based plugin settings by default, plus Tokio-backed plugin settings with `tokio` | `std` / Tokio |
| `fraktor-persistence-typed` | `PersistenceTypedBundle`: wires journal and snapshot plugins for typed persistent behaviors | Optional `std` |
| `fraktor-persistence-query` | `PersistenceQuery`, `ReadJournal`, `DurableStateStoreQuery`, and `EventEnvelope` query APIs | `no_std` + `alloc` |

### Configuration

The `fraktor-config-*` crates are developed in [config-rs](https://github.com/fraktor-io/config-rs) and come from crates.io.

| Crate | Role | Environment |
|:---|:---|:---|
| `fraktor-config-port` | Port traits for include resolution (`IncludeResolver`) and environment reads (`EnvProvider`) | `no_std` + `alloc` |
| `fraktor-config-domain` | Value objects and decision logic for HOCON literals, paths, includes, merges, and resolution | `no_std` |
| `fraktor-config-kernel` | HOCON and JSON parser, resolver, renderer, and typed path-based reads | `no_std` + `alloc` |

### Coordination and cluster domains

| Crate | Role | Environment |
|:---|:---|:---|
| `fraktor-coordination-domain` | Pure lease ownership and heartbeat decision rules for Lean 4 verification | `no_std` |
| `fraktor-coordination` | `Lease` and `LeaseProvider` coordination API | `no_std` + `alloc` |
| `fraktor-cluster-domain` | Pure cluster membership and `AppVersion` domain types for Lean 4 verification | `no_std` |
| `fraktor-cluster-sharding-domain` | Pure sharding entity, coordinator, and allocation rules for Lean 4 verification | `no_std` |
| `fraktor-distributed-data-domain` | Pure CRDT (`LwwRegister`, `VersionVector`, `PruningState`, majority) models for Lean 4 verification | `no_std` |

### Edge

| Crate | Role | Environment |
|:---|:---|:---|
| `fraktor-edge-port` | Port traits for the link, codec, clock, and timer, plus wire frame types | `no_std` + `alloc` |
| `fraktor-edge-domain` | Session, sequence, credit, and offline queue decisions | `no_std` |
| `fraktor-edge-kernel` | `EdgeClientBridge` and `EdgeGatewayProxy` without I/O, plus the byte format of frames | `no_std` + `alloc` |
| `fraktor-edge-adaptor-tokio` | Tokio TCP hub and `TokioEdgeGateway` adaptor | `std` + Tokio |
| `fraktor-edge` | Bundle that creates the `client` and `gateway` entry points from `EdgeConfig` | `no_std` |

### Testkits

| Crate | Role | Environment |
|:---|:---|:---|
| `fraktor-testkit` | Test actors and probes for the classic actor kernel | `std` |
| `fraktor-testkit-typed` | `BehaviorTestKit`, `ActorTestKit`, `TestProbe`, and `LoggingTestKit` | `std` |
| `fraktor-stream-testkit` | `TestSubscriber`, `TestPublisher`, and `TestSink` stream probes | `std` |
| `fraktor-remote-testkit` | `FakeClock`, `FakeTimer`, and `FakeTransport` | `std` |
| `fraktor-persistence-testkit` | In-memory plugins and fault injection for persistent actor tests | `std` |
| `fraktor-persistence-tck` | Conformance suites (TCK) for third-party persistence plugins | `std` |

## Related pages

- [Architecture](architecture.md) — Layered crate design, dependency direction, and `no_std` boundaries.
- [Pekko Differences](pekko-differences.md) — Compatibility policy, Rust adaptations, and difference tracking.
- [Glossary](glossary.md) — Core terms used across actor, stream, remote, and persistence documentation.
