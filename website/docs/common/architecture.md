# Architecture

English | [日本語](architecture.ja.md)

`fraktor-rs` separates each subsystem into five distinct crate roles: `*-port`, `*-domain`, `*-kernel`, `*-adaptor-*`, and public facade bundles. This layout keeps the runtime `no_std`-compatible, isolates host I/O, and exposes pure decision logic to formal verification.

## Layer overview

| Layer | Examples | Dependencies | Environment |
|:---|:---|:---|:---|
| **Port (`*-port`)** | `fraktor-actor-port`, `fraktor-stream-port`, `fraktor-remote-port` | Zero workspace or external dependencies | `no_std` |
| **Domain (`*-domain`)** | `fraktor-actor-kernel-domain`, `fraktor-actor-typed-domain`, `fraktor-stream-kernel-domain`, `fraktor-remote-kernel-domain` | Zero workspace or external dependencies | `no_std` |
| **Kernel (`*-kernel`, `*-typed`)** | `fraktor-actor-kernel`, `fraktor-actor-typed`, `fraktor-stream-kernel`, `fraktor-remote-kernel` | Corresponding `*-port` and `*-domain` crates (plus minimal `no_std` sync crates where needed) | `no_std` + `alloc` |
| **Adaptor (`*-adaptor-*`)** | `fraktor-actor-adaptor-std`, `fraktor-actor-adaptor-tokio`, `fraktor-stream-adaptor-std`, `fraktor-stream-adaptor-deflate`, `fraktor-stream-adaptor-zstd` | Corresponding `*-port` crate and the target runtime or codec crate | `std` (except `deflate`, which is `no_std` + `alloc`) |
| **Public facade / bundle** | `fraktor-actor`, `fraktor-stream` | Kernel, port, and feature-gated adaptors | Optional `std` (`fraktor-actor`) / `std` (`fraktor-stream`) |

## Why each layer exists

### Port (`*-port`)

Port crates define the traits through which a kernel reaches the outside world: execution hosts, clocks, spawners, logging sinks, compression codecs, and transport boundaries. Keeping `*-port` dependency-free ensures that kernels and adaptors meet only at narrow, stable trait interfaces without pulling platform types into core logic.

### Domain (`*-domain`)

Domain crates hold pure value objects, state transitions, and decision functions with zero dependencies. Because they contain no I/O, locks, or external crates, Charon and Aeneas can translate the entire crate directly into Lean 4 for machine-checked proofs.

### Kernel (`*-kernel` and `fraktor-actor-typed`)

Kernel crates implement the runtime state machines—actor scheduling, supervision, typed behaviors, reactive stream graphs, and remote protocol framing—strictly against `*-port` and `*-domain`. Isolating kernels from `std` and async runtimes guarantees that the same implementation runs identically on desktop servers, deterministic tests, and bare-metal `thumbv7em-none-eabihf` targets.

### Adaptor (`*-adaptor-*`)

Adaptor crates implement `*-port` traits for a concrete host environment or codec, such as the Rust standard library, Tokio, `miniz_oxide`, or `zstd`. Separating adaptors lets downstream binaries pay only for the runtime and optional codecs they actually link.

### Public facade bundles

Facade crates (`fraktor-actor`, `fraktor-stream`) wire a kernel together with feature-gated adaptors so applications have a single entry point for normal `std` or Tokio builds. For `fraktor-actor`, the bundle declares `links = "fraktor_actor_execution_host"` so Cargo prevents two conflicting execution host providers from being linked into the same binary.

## Dependency direction

Dependencies always point inward toward `*-port` and `*-domain`, and never from `kernel` back to `adaptor` or `testkit`:

```text
                 +-------------------+
                 |  Public Facade    |  (fraktor-actor, fraktor-stream)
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
- `fraktor-remote-kernel` depends on `fraktor-remote-port`, `fraktor-remote-kernel-domain`, and `fraktor-actor-kernel-domain`, keeping the remote protocol sans-IO.
- Testkits (`fraktor-testkit`, `fraktor-testkit-typed`, `fraktor-stream-testkit`) sit outside production crates so test-only helpers never leak into production builds.

## `no_std` vs `std` boundaries

1. **No `std` in non-test kernels:** `fraktor-actor-kernel`, `fraktor-actor-typed`, `fraktor-stream-kernel`, and `fraktor-remote-kernel` (with default features) forbid `std` usage and `#[cfg(feature = "std")]` guards in kernel code.
2. **Synchronization primitives:** The actor kernel uses its own `no_std`-safe `Arc` and `Weak` wrappers backed by portable atomics, avoiding direct `std::sync` dependencies and keeping 32-bit embedded targets without 64-bit atomics working via `critical-section`.
3. **Blocking APIs are feature-gated:** Operations that block a calling thread (such as `ActorSystem::close` and blocking wait drivers) live behind the `blocking-api` feature on `fraktor-actor-kernel`, which `fraktor-actor` enables only when its `std` feature is active.
4. **Execution host randomness:** Actor system UIDs come from `ExecutionHost::random_u64` supplied by the linked adaptor. Standard-library builds use `fraktor-actor-adaptor-std`; a `no_std` binary supplies its own platform adaptor for randomness and scheduling.

## Related pages

- [Overview](overview.md) — Project goals and full workspace crate map.
- [Pekko Differences](pekko-differences.md) — How `no_std` and Rust ownership shape differences from Pekko v2.0.0.
- [Glossary](glossary.md) — Definitions of core architectural and runtime terms.
