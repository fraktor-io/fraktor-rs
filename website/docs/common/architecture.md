# Architecture

English | [日本語](architecture.ja.md)

The workspace separates runtime logic from host I/O. Actors, streams, and remoting use the five roles below. Persistence currently provides only a domain and a port crate.

## Layer overview

| Layer | Examples | Dependencies | Environment |
|:---|:---|:---|:---|
| **Port (`*-port`)** | `fraktor-actor-port`, `fraktor-stream-port`, `fraktor-remote-port`, `fraktor-persistence-port` | Zero workspace or external dependencies | `no_std` |
| **Domain (`*-domain`)** | `fraktor-actor-kernel-domain`, `fraktor-actor-typed-domain`, `fraktor-stream-kernel-domain`, `fraktor-remote-kernel-domain`, `fraktor-persistence-domain` | Zero workspace or external dependencies | `no_std` |
| **Kernel (`*-kernel`, `*-typed`)** | `fraktor-actor-kernel`, `fraktor-actor-typed`, `fraktor-stream-kernel`, `fraktor-stream-typed`, `fraktor-remote-kernel` | Corresponding `*-port` and `*-domain` crates, plus lower kernels (`fraktor-actor-typed` and `fraktor-stream-kernel` build on `fraktor-actor-kernel`, `fraktor-stream-typed` builds on the actor kernel, typed, and stream kernels, and `fraktor-remote-kernel` also uses `fraktor-actor-kernel-domain`) and minimal `no_std` sync crates where needed | `no_std` + `alloc` |
| **Adaptor (`*-adaptor-*`)** | `fraktor-actor-adaptor-std`, `fraktor-actor-adaptor-tokio`, `fraktor-stream-adaptor-std`, `fraktor-stream-adaptor-deflate`, `fraktor-stream-adaptor-zstd`, `fraktor-remote-adaptor-std`, `fraktor-remote-adaptor-tokio` | Corresponding `*-port` crate and the target runtime or codec crate | `std` (except `deflate`, which is `no_std` + `alloc`) |
| **Public facade / bundle** | `fraktor-actor`, `fraktor-stream`, `fraktor-remote` | Kernels and ports with feature-selected actor and remote adaptors or all stream adaptors | Optional `std` for actors and remoting, required for streams |

## Why each layer exists

### Port (`*-port`)

Port crates define the traits through which a kernel reaches the outside world: execution hosts, clocks, spawners, logging sinks, compression codecs, and transport boundaries. Keeping `*-port` dependency-free ensures that kernels and adaptors meet only at narrow, stable trait interfaces without pulling platform types into core logic.

### Domain (`*-domain`)

Domain crates hold pure value objects, state transitions, and decision functions with zero dependencies. Because they contain no I/O, locks, or external crates, Charon and Aeneas can translate the entire crate directly into Lean 4 for machine-checked proofs.

### Kernel (`*-kernel`, `fraktor-actor-typed`, and `fraktor-stream-typed`)

Kernel crates implement the runtime state machines—actor scheduling, supervision, typed behaviors, reactive stream graphs, and remote protocol framing—against `*-port`, `*-domain`, and lower kernels only. `fraktor-actor-typed` and `fraktor-stream-kernel` build on `fraktor-actor-kernel`, and `fraktor-stream-typed` builds on the actor, typed, and stream kernels. Isolating kernels from `std` and async runtimes lets the same implementation compile and run on desktop servers, deterministic tests, and bare-metal `thumbv7em-none-eabihf` targets. Runtime behavior still depends on what the host supplies. For example, a standard-library boundary supplies an `UnwindCatcher`, so actor panics go to supervision, while a boundary without a failure catcher lets them unwind to the caller.

### Adaptor (`*-adaptor-*`)

Adaptor crates implement `*-port` traits for a concrete host environment or codec, such as the Rust standard library, Tokio, `miniz_oxide`, or `zstd`. Separating adaptors keeps platform and codec crates out of the kernels. A binary that depends on kernel and port crates directly links only the adaptors it picks. The `fraktor-stream` facade always links its `std`, `deflate`, and `zstd` adaptors, so a binary that must leave out a codec such as `zstd` depends on `fraktor-stream-kernel` and the adaptors it needs instead of on the facade.

### Public facade bundles

Facade crates (`fraktor-actor`, `fraktor-stream`, `fraktor-remote`) wire a kernel together with adaptors so applications have a single entry point for normal `std` or Tokio builds. `fraktor-actor` selects its actor adaptors through features (`std`, `tokio`). `fraktor-stream` links all three stream adaptors unconditionally. `fraktor-actor` defines the binary's execution host with `define_execution_host!` and declares `links = "fraktor_actor_execution_host"`. Cargo compares `links` values only among packages that declare one, so the declaration stops two `fraktor-actor` builds from being linked together. It does not stop a crate without that declaration from defining a second host. With two host definitions, the binary either fails to link on the duplicate symbol or links one of them.

`fraktor-remote` enables the standard TCP adaptor by default. Its `tokio` feature also enables `std`, so both bundles are available. Disabling both features leaves neither bundle exported.

## Dependency direction

Dependencies always point inward toward `*-port` and `*-domain`, and never from `kernel` back to `adaptor` or `testkit`:

```text
                 +-------------------+
                 |  Public Facade    |  (fraktor-actor, fraktor-stream, fraktor-remote)
                 +---------+---------+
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

- `fraktor-actor-typed` builds on `fraktor-actor-kernel`, `fraktor-actor-port`, `fraktor-actor-typed-domain`, and `fraktor-actor-kernel-domain` (for public value objects), mirroring how Pekko's typed layer sits on classic.
- `fraktor-stream-kernel` depends on `fraktor-actor-kernel`, `fraktor-actor-port`, `fraktor-stream-port`, and `fraktor-stream-kernel-domain`.
- `fraktor-stream-typed` depends on `fraktor-actor-kernel`, `fraktor-actor-typed`, and `fraktor-stream-kernel`, connecting typed actors to stream stages.
- `fraktor-remote-kernel` depends on `fraktor-remote-port`, `fraktor-remote-kernel-domain`, and `fraktor-actor-kernel-domain`, keeping the remote protocol sans-IO.
- Testkits (`fraktor-testkit`, `fraktor-testkit-typed`, `fraktor-stream-testkit`, and `fraktor-remote-testkit`) sit outside production crates so test-only helpers never leak into production builds.

## `no_std` vs `std` boundaries

1. **No `std` in non-test kernels:** `fraktor-actor-kernel`, `fraktor-actor-typed`, `fraktor-stream-kernel`, `fraktor-stream-typed`, and `fraktor-remote-kernel` (with default features) forbid `std` usage and `#[cfg(feature = "std")]` guards in kernel code.
2. **Synchronization primitives:** The actor kernel uses its own `no_std`-safe `Arc` and `Weak` wrappers backed by portable atomics, avoiding direct `std::sync` dependencies and keeping 32-bit embedded targets without 64-bit atomics working via `critical-section`.
3. **Blocking APIs are feature-gated:** Operations that block a calling thread (such as `ActorSystem::close` and blocking wait drivers) live behind the `blocking-api` feature on `fraktor-actor-kernel`. Cargo unifies features across the dependency graph, so the APIs are present whenever any crate in the build enables that feature. `fraktor-actor` enables it through its `std` feature, and `fraktor-stream` enables it through `fraktor-stream-kernel`'s `blocking-api` feature, even when `fraktor-actor` is built without `std`. Check whether `fraktor-actor-kernel/blocking-api` is enabled, not whether `fraktor-actor` enables `std`.
4. **Execution host randomness:** Actor system UIDs come from `ExecutionHost::random_u64` of the linked execution host. With `std`, `fraktor-actor` links the host of `fraktor-actor-adaptor-std`. With `std` disabled, `fraktor-actor` still defines a stand-in host whose `random_u64` panics, so creating an actor system through the facade panics, and defining a second host conflicts with the facade's definition. A `no_std` binary that needs its own host depends on `fraktor-actor-kernel` and `fraktor-actor-port` directly instead of on `fraktor-actor`, and invokes `define_execution_host!` exactly once with a platform host that supplies randomness and scheduling. When `fraktor-actor-kernel/blocking-api` is enabled, the host must also implement `DeadlineTimer` and be registered with `define_execution_host!(Host, deadlines)`, because every actor system reads the deadline timer when it starts. With `define_execution_host!(Host)` alone, such a binary fails to link.

## Related pages

- [Overview](overview.md) — Project goals and full workspace crate map.
- [Pekko Differences](pekko-differences.md) — How `no_std` and Rust ownership shape differences from Pekko v2.0.0.
- [Glossary](glossary.md) — Definitions of core architectural and runtime terms.
