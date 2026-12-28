# Pekko Differences

English | [日本語](pekko-differences.ja.md)

`fraktor-rs` targets behavioral parity with [Apache Pekko](https://pekko.apache.org/) v2.0.0. Compatible extensions must preserve Pekko's default behavior, and every remaining difference is explicitly classified and tracked in the repository.

## Compatibility policy

1. **Pekko v2.0.0 semantics come first.** Upstream Pekko specifications are ported as tests before implementation so that observable runtime behavior—lifecycle ordering, supervision escalation, dead letters, stream backpressure, and remote framing—matches Pekko v2.0.0 by default.
2. **Clean-room implementation.** `fraktor-rs` is implemented from Apache Pekko v2.0.0 public behavior and specifications, the Rust standard library, and approved Apache-2.0 / MIT / BSD / MPL-2.0 / Unicode-3.0 dependencies. It does not copy or depend on OpenJDK or GPL-family code.
3. **Temporary divergences are resolved first.** When an in-progress feature temporarily differs from Pekko v2.0.0, it is recorded with a tracking issue and prioritized ahead of new porting work.

## Intentional Rust and `no_std` adaptations

Some differences come directly from the Rust language model or from supporting `no_std` environments without a JVM. These are permanent environment differences rather than temporary gaps:

### Ownership, borrowing, and value semantics

- **Explicit cloning and sharing:** In Java/Scala, references are implicitly shared on the garbage-collected heap. In Rust, sending a payload to multiple actors or retaining a value after passing it requires explicit `Clone` or `Arc` sharing, and cross-thread shared references require `Sync` in addition to `Send`.
- **Exclusive mutable borrows:** Rust enforces aliasing rules (`&mut`) at compile time. Callback reentrancy and nested stash operations cannot hold overlapping mutable references to the same actor cell, so state is extracted or queued before invoking user callbacks.
- **No universal reference identity or `finally` on `Drop`:** Rust values do not carry a JVM object identity or universal `equals` implementation unless a type implements `PartialEq`/`Eq`. Cleanup runs deterministically via `Drop` on normal scope exit and during unwinding. Under `panic = "abort"`, a panic terminates the process without running `Drop`, so cleanup must not rely on it in that configuration. Panics during `Drop` cannot be wrapped in a Java-style `finally` block.

### `no_std` and execution host boundaries

- **No implicit blocking or thread interruption:** In `no_std` builds, the kernel has no built-in OS threads, thread-interrupt flags, or blocking wait primitives. Blocking APIs (such as `ActorSystem::close`) are gated behind the `blocking-api` / `std` features, and deterministic single-thread hosts drive execution explicitly through `run_until_idle`.
- **Panic and unwinding behavior:** JVM fatal exceptions and stack overflows can be observed differently from Rust panics. Under `no_std` or `panic = "abort"`, panics cannot be caught via `std::panic::catch_unwind`. After a fatal error with `FatalErrorSettings::exit_on_fatal_error` on (the default, mirroring Pekko's `jvm-exit-on-fatal-error`), the actor system calls its `ShardBoundary::exit_on_fatal_error` hook. The standard channel and Tokio boundaries exit the process there. A custom boundary that keeps the default hook returns without exiting, and the system then terminates in order, as it does when the setting is off. That termination runs `post_stop` and each termination callback once, and it does not repeat actor hooks that the fatal unwind interrupted.
- **The process ends with `main`:** The threads of a Pekko system keep the JVM alive after `main` has returned (`pekko.daemonic = off`). A Rust process ends when `main` returns, even if an actor system still runs. Wait for `ActorSystem::when_terminated` at the end of `main`, or let `main` own the `ActorSystem`. The [guides](../user/guides.md) show both.
- **Pluggable clocks and randomness:** Wall-clock timestamps, monotonic timers, and actor system UIDs are supplied through `fraktor-actor-port` traits rather than global OS calls.

### Zero-cost generics and strong domain types

- **Compile-time typed protocols:** `fraktor-actor-typed-kernel` expresses message protocols with `Behavior<T>` and `ActorRef<T>` using Rust generics instead of JVM type erasure and runtime downcasts.
- **Illegal states made unrepresentable:** Domain primitives encode invariants in the type system. For example, `Address` stores network ports as `u16`, making out-of-range port numbers impossible to construct instead of checking them at runtime.

## How differences are tracked

All known differences from Apache Pekko v2.0.0 are recorded in the repository under [`docs/pekko-differences/`](https://github.com/fraktor-io/fraktor-rs/tree/main/docs/pekko-differences) using one YAML file per difference.

To check whether a subsystem is available, consult the [crate map](overview.md). For example, `fraktor-persistence-adaptor-std` ships file-based stores, and any other storage backend implements the contracts in `fraktor-persistence-port`.

Each entry records seven fields:

| Field | Purpose |
|:---|:---|
| `category` | Classifies the entry as a temporary divergence to fix or a permanent environment/design difference |
| `topic` | Short summary of the behavioral difference |
| `pekko_source` | Reference to the corresponding Apache Pekko v2.0.0 source location (when applicable) |
| `current_behavior` | Exact behavior currently observed in `fraktor-rs` |
| `issue` | Tracking GitHub issue number |
| `resolution_plan` | Planned milestone or PR for temporary divergences |
| `status` | `open` for temporary divergences; `—` for permanent environment or design differences |

Two strict rules govern this directory:

- **No unlisted divergences:** Every behavioral gap or exclusion must have a corresponding YAML file.
- **Delete on resolution:** When a temporary divergence is fixed to match Pekko v2.0.0, its YAML file is deleted in the same PR rather than left behind with a closed status. Automated CI checks enforce schema validity and consistency with the test-parity ledger.

## Related pages

- [Overview](overview.md) — Core goals and workspace crate map.
- [Architecture](architecture.md) — How `*-port`, `*-domain`, and `*-kernel` enforce `no_std` boundaries.
- [Glossary](glossary.md) — Definitions of terms referenced in compatibility records.
