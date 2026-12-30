# Architecture

English | [日本語](architecture.ja.md)

The workspace separates runtime logic from host I/O. Actors, streams, remoting, persistence, configuration, and edge sessions use the roles below. Each crate is in `crates/<group>/<role>`.

## Layer overview

| Layer | Examples | Dependencies | Environment |
|:---|:---|:---|:---|
| **Port (`*-port`)** | `fraktor-actor-port`, `fraktor-stream-port`, `fraktor-remote-port`, `fraktor-persistence-port`, `fraktor-edge-port` | Zero workspace or external dependencies | `no_std` |
| **Domain (`*-domain`)** | `fraktor-actor-domain`, `fraktor-actor-typed-domain`, `fraktor-stream-domain`, `fraktor-remote-domain`, `fraktor-persistence-domain`, `fraktor-persistence-typed-domain`, `fraktor-coordination-domain`, `fraktor-cluster-domain`, `fraktor-cluster-sharding-domain`, `fraktor-distributed-data-domain`, `fraktor-edge-domain` | Zero workspace or external dependencies | `no_std` |
| **Kernel (`*-kernel`, `*-typed`)** | `fraktor-actor-kernel`, `fraktor-actor-typed-kernel`, `fraktor-stream-kernel`, `fraktor-stream-typed-kernel`, `fraktor-remote-kernel`, `fraktor-persistence-kernel`, `fraktor-persistence-typed-kernel`, `fraktor-edge-kernel` | Corresponding `*-port` and `*-domain` crates, plus lower kernels (`fraktor-actor-typed-kernel`, `fraktor-stream-kernel`, `fraktor-remote-kernel`, and `fraktor-persistence-kernel` build on `fraktor-actor-kernel`, and `fraktor-stream-typed-kernel` builds on the actor kernel, typed, and stream kernels) and minimal `no_std` sync crates where needed | `no_std` + `alloc` |
| **Adaptor (`*-adaptor-*`)** | `fraktor-actor-adaptor-std`, `fraktor-actor-adaptor-tokio`, `fraktor-actor-adaptor-wasm`, `fraktor-actor-adaptor-embassy`, `fraktor-stream-adaptor-std`, `fraktor-stream-adaptor-tokio`, `fraktor-stream-adaptor-deflate`, `fraktor-stream-adaptor-zstd`, `fraktor-remote-adaptor-std`, `fraktor-remote-adaptor-tokio`, `fraktor-persistence-adaptor-std`, `fraktor-persistence-adaptor-tokio`, `fraktor-edge-adaptor-tokio` | Corresponding `*-port` crate and the target runtime or codec crate. The `wasm`, `embassy`, and persistence adaptors also depend on their kernel | `std` (except `deflate` and `embassy`, which are `no_std` + `alloc`) |
| **Public facade / bundle** | `fraktor-actor`, `fraktor-actor-typed`, `fraktor-stream`, `fraktor-stream-typed`, `fraktor-remote`, `fraktor-persistence`, `fraktor-persistence-typed`, `fraktor-persistence-query`, `fraktor-coordination`, `fraktor-edge` | Kernels and ports with feature-selected actor, remote, and persistence adaptors or all stream adaptors. `fraktor-edge` wires the `no_std` kernel without an adaptor | Optional `std` for actors, remoting, and persistence, required for streams, `no_std` for coordination, persistence query, and edge |

## Why each layer exists

### Port (`*-port`)

Port crates define the traits through which a kernel reaches the outside world: execution hosts, clocks, spawners, logging sinks, compression codecs, and transport boundaries. Keeping `*-port` dependency-free ensures that kernels and adaptors meet only at narrow, stable trait interfaces without pulling platform types into core logic.

### Domain (`*-domain`)

Domain crates hold pure value objects, state transitions, and decision functions with zero dependencies. Because they contain no I/O, locks, or external crates, Charon and Aeneas can translate the entire crate directly into Lean 4 for machine-checked proofs.

### Kernel (`*-kernel` and `fraktor-actor-typed`)

Kernel crates implement the runtime state machines—actor scheduling, supervision, typed behaviors, reactive stream graphs, and remote protocol framing—against `*-port`, `*-domain`, and lower kernels only. `fraktor-actor-typed-kernel` and `fraktor-stream-kernel` build on `fraktor-actor-kernel`, and `fraktor-stream-typed-kernel` builds on the actor, typed, and stream kernels. Isolating kernels from `std` and async runtimes lets the same implementation compile and run on desktop servers, deterministic tests, and bare-metal `thumbv7em-none-eabihf` targets. Runtime behavior still depends on what the host supplies. For example, a standard-library boundary supplies an `UnwindCatcher`, so actor panics go to supervision, while a boundary without a failure catcher lets them unwind to the caller.

### Adaptor (`*-adaptor-*`)

Adaptor crates implement `*-port` traits for a concrete host environment or codec, such as the Rust standard library, Tokio, `miniz_oxide`, or `zstd`. Separating adaptors keeps platform and codec crates out of the kernels. A binary that depends on kernel and port crates directly links only the adaptors it picks. The `fraktor-stream` facade always links its `std`, `deflate`, and `zstd` adaptors, so a binary that must leave out a codec such as `zstd` depends on `fraktor-stream-kernel` and the adaptors it needs instead of on the facade.

### Public facade bundles

Facade crates (`fraktor-actor`, `fraktor-stream`, `fraktor-remote`, `fraktor-persistence`) wire a kernel together with adaptors so applications have a single entry point for normal `std` or Tokio builds. `fraktor-edge` wires the edge kernel, and the application supplies the port implementations. `fraktor-actor` selects its actor adaptors through features (`std`, `tokio`, `wasm`, `embassy`). `fraktor-stream` links all three stream adaptors unconditionally. `fraktor-actor` defines the binary's execution host with `define_execution_host!` and declares `links = "fraktor_actor_execution_host"`. Cargo compares `links` values only among packages that declare one, so the declaration stops two `fraktor-actor` builds from being linked together. It does not stop a crate without that declaration from defining a second host. With two host definitions, the binary either fails to link on the duplicate symbol or links one of them.

`fraktor-remote` and `fraktor-persistence` enable their standard-library adaptor by default. The `tokio` feature of each crate also enables `std`. In `fraktor-remote`, `tokio` adds `TokioRemoteBundle` next to `StdRemoteBundle`. In `fraktor-persistence`, it adds the Tokio plugin builders to the single `PersistenceBundle`. With both features disabled, neither crate exports a bundle.

`fraktor-persistence-typed` builds on `fraktor-persistence` and forwards its features `std`, `config`, and `tokio`. Its `PersistenceTypedBundle` holds one journal and one snapshot store, registers both in a `PersistenceSetup`, and binds an `EventSourcedBehavior` to them. The type exists without `std` as well, and only its constructor for files needs that feature.

## Dependency direction

Dependencies always point inward toward `*-port` and `*-domain`, and never from `kernel` back to `adaptor` or `testkit`:

```text
                 +-------------------+
                 |  Public Facade    |  (fraktor-actor, fraktor-stream, fraktor-remote,
                 +---------+---------+   fraktor-persistence, fraktor-edge)
                    /             \
                   v               v
         +-----------------+   +-------------------+
         |  Adaptor        |   |  Kernel / Typed   |
         |  (*-adaptor-*)  |   |  (*-kernel,       |
         +--------+--------+   |   *-typed)        |
                  |            +----+---------+----+
                  |                 |         |
                  v                 v         v
             +---------+       +---------+  +-----------+
             |  Port   |<------|  Port   |  |  Domain   |
             | (*-port)|       | (*-port)|  | (*-domain)|
             +---------+       +---------+  +-----------+
```

Cross-subsystem dependencies follow the same rule:

- `fraktor-actor-typed-kernel` builds on `fraktor-actor-kernel`, `fraktor-actor-port`, `fraktor-actor-typed-domain`, and `fraktor-actor-domain` (for public value objects), mirroring how Pekko's typed layer sits on classic.
- `fraktor-stream-kernel` depends on `fraktor-actor-kernel`, `fraktor-actor-port`, `fraktor-stream-port`, and `fraktor-stream-domain`.
- `fraktor-stream-typed-kernel` depends on `fraktor-actor-kernel`, `fraktor-actor-typed-kernel`, and `fraktor-stream-kernel`, connecting typed actors to stream stages.
- `fraktor-remote-kernel` depends on `fraktor-remote-port`, `fraktor-remote-domain`, `fraktor-actor-kernel`, `fraktor-actor-domain`, and `fraktor-actor-port`, keeping the remote protocol sans-IO.
- `fraktor-persistence-kernel` depends on `fraktor-persistence-port`, `fraktor-persistence-domain`, `fraktor-actor-kernel`, and `fraktor-actor-port`.
- `fraktor-persistence-typed-kernel` builds on `fraktor-persistence-kernel`, `fraktor-persistence-port`, `fraktor-persistence-domain`, `fraktor-persistence-typed-domain`, `fraktor-actor-typed-kernel`, `fraktor-actor-kernel`, and `fraktor-actor-port`. No classic persistence crate depends on `fraktor-persistence-typed-domain`.
- `fraktor-persistence-typed` depends on `fraktor-persistence`, `fraktor-persistence-typed-kernel`, `fraktor-persistence-kernel`, and `fraktor-persistence-port`. No crate in `crates/persistence` depends on it.
- The `fraktor-edge*` crates depend only on crates of their own group.
- `fraktor-remote-kernel` and the `config` features of the bundles read HOCON with `fraktor-config-kernel` from crates.io. The `fraktor-config-*` crates are developed in [config-rs](https://github.com/fraktor-io/config-rs) and depend only on each other.
- `fraktor-persistence-tck` depends on `fraktor-persistence-kernel`, `fraktor-persistence-port`, and the classic actor crates. It never depends on `fraktor-persistence-testkit`, which runs the conformance suites on its own plugins as a dev-dependency.
- Testkits (`fraktor-testkit`, `fraktor-testkit-typed`, `fraktor-stream-testkit`, `fraktor-remote-testkit`, `fraktor-persistence-testkit`, and `fraktor-persistence-tck`) sit outside production crates so test-only helpers never leak into production builds.

## `no_std` vs `std` boundaries

1. **No `std` in non-test kernels:** `fraktor-actor-kernel`, `fraktor-actor-typed-kernel`, `fraktor-stream-kernel`, `fraktor-stream-typed-kernel`, `fraktor-remote-kernel` (with default features), `fraktor-persistence-kernel`, and `fraktor-edge-kernel` forbid `std` usage and `#[cfg(feature = "std")]` guards in kernel code.
2. **Synchronization primitives:** The actor kernel uses its own `no_std`-safe `Arc` and `Weak` wrappers backed by portable atomics, avoiding direct `std::sync` dependencies and keeping 32-bit embedded targets without 64-bit atomics working via `critical-section`.
3. **Blocking APIs are feature-gated:** Operations that block a calling thread (such as `ActorSystem::close` and blocking wait drivers) live behind the `blocking-api` feature on `fraktor-actor-kernel`. Cargo unifies features across the dependency graph, so the APIs are present whenever any crate in the build enables that feature. `fraktor-actor` enables it through its `std` feature, and `fraktor-stream` enables it through `fraktor-stream-kernel`'s `blocking-api` feature, even when `fraktor-actor` is built without `std`. Check whether `fraktor-actor-kernel/blocking-api` is enabled, not whether `fraktor-actor` enables `std`.
4. **Execution host randomness:** Actor system UIDs come from `ExecutionHost::random_u64` of the linked execution host. With `std`, `fraktor-actor` links the host of `fraktor-actor-adaptor-std`. With `std` disabled, the `wasm` or `embassy` feature links the host of that adaptor. Without `std`, enable only one of the two. With all three features disabled, `fraktor-actor` still defines a stand-in host whose `random_u64` panics, so creating an actor system through the facade panics, and defining a second host conflicts with the facade's definition. A `no_std` binary that needs its own host depends on `fraktor-actor-kernel` and `fraktor-actor-port` directly instead of on `fraktor-actor`, and invokes `define_execution_host!` exactly once with a platform host that supplies randomness and scheduling.

## Related pages

- [Overview](overview.md) — Project goals and full workspace crate map.
- [Pekko Differences](pekko-differences.md) — How `no_std` and Rust ownership shape differences from Pekko v2.0.0.
- [Glossary](glossary.md) — Definitions of core architectural and runtime terms.
