<p align="center">
  <img src="docs/assets/logo.png" alt="fraktor-rs logo" width="180" />
</p>

# fraktor-rs

A typed-first actor, stream, remoting, and persistence runtime for Rust. It pairs `no_std` kernels and a Port and Adaptor architecture with formal verification in Quint, model-based testing (MBT), and Lean 4.

English | [日本語](README.ja.md)

**Project status** · Main Smoke runs on every push to `main`. See [Main PR CI](https://github.com/fraktor-io/fraktor-rs/actions/workflows/main-pr-ci.yml?query=event%3Apull_request) for pull request checks.

| Category | Badges |
| --- | --- |
| **CI** | [![Main Smoke](https://github.com/fraktor-io/fraktor-rs/actions/workflows/main-smoke.yml/badge.svg?branch=main&event=push)](https://github.com/fraktor-io/fraktor-rs/actions/workflows/main-smoke.yml?query=branch%3Amain+event%3Apush) |
| **Rust / Toolchain** | [![MSRV: 1.95](https://img.shields.io/badge/MSRV-1.95-orange.svg)](Cargo.toml) [![no_std](https://img.shields.io/badge/no__std-kernel-lightgrey.svg)](https://doc.rust-lang.org/reference/names/preludes.html#the-no_std-attribute) |
| **Reviews** | [![CodeRabbit Pull Request Reviews](https://img.shields.io/coderabbit/prs/github/fraktor-io/fraktor-rs?utm_source=oss&utm_medium=github&utm_campaign=fraktor-io%2Ffraktor-rs&labelColor=171717&color=FF570A&link=https%3A%2F%2Fcoderabbit.ai&label=CodeRabbit+Reviews)](https://coderabbit.ai) [![Sourcery](https://img.shields.io/badge/Sourcery-enabled-brightgreen)](https://sourcery.ai) |
| **Quality & Metrics** | [![SonarQube Cloud Quality Gate](https://sonarcloud.io/api/project_badges/measure?project=fraktor-io_fraktor-rs&metric=alert_status)](https://sonarcloud.io/dashboard?id=fraktor-io_fraktor-rs) [![Coverage](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/fraktor-io/fraktor-rs/badges/coverage.json)](https://github.com/fraktor-io/fraktor-rs/actions/workflows/linux-coverage.yml) [![Lines of code](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/fraktor-io/fraktor-rs/badges/loc.json)](https://github.com/fraktor-io/fraktor-rs/actions/workflows/line-count.yml) [![Rust lines of code](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/fraktor-io/fraktor-rs/badges/loc-rust.json)](https://github.com/fraktor-io/fraktor-rs/actions/workflows/line-count.yml) |
| **Security & Dependencies** | [![Renovate](https://img.shields.io/badge/renovate-enabled-brightgreen.svg)](https://renovatebot.com) [![Dependabot Alerts](https://img.shields.io/badge/dependabot-alerts-025e8c.svg)](https://github.com/fraktor-io/fraktor-rs/security/dependabot) |
| **License** | [![License: Apache-2.0](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE-APACHE) |

See [GitHub Actions](https://github.com/fraktor-io/fraktor-rs/actions) for all workflow runs. Failures of the core scheduled and verification workflows on `main` (CI, Main Smoke, Quint Verify, and Docs deploy) are tracked automatically as GitHub Issues.

> **Development in progress.** The crates are not on crates.io yet (every crate has `publish = false`). The actor, stream, remote, and persistence kernels and domain crates build without `std` (checked against `thumbv7em-none-eabihf` in CI for the actor stack). Behavior aligns with [Apache Pekko](https://pekko.apache.org/) v2.0.0, with remaining differences tracked in [docs/pekko-differences/](docs/pekko-differences/README.md).

## Highlights

- **Typed-first actor model.** `fraktor-actor-typed-kernel` models actors with `Behavior<T>`, `Behaviors`, and `ActorRef<T>` so message protocols are checked at compile time. Supervision, timers, and stash live in the same `no_std` typed layer.
- **Reactive stream runtime.** `fraktor-stream-kernel` provides a `no_std` reactive stream execution kernel with `fraktor-stream-typed-kernel` for typed materialization, `fraktor-stream-adaptor-deflate` and `fraktor-stream-adaptor-zstd` for compression codecs, `fraktor-stream` as the `std` bundle, and `fraktor-stream-testkit` for stream probes.
- **Sans-IO remoting and persistence foundations.** `fraktor-remote-kernel`, `fraktor-remote-port`, and `fraktor-remote-adaptor-std` implement Artery remoting with deterministic fakes in `fraktor-remote-testkit`. `fraktor-persistence-port` defines the `no_std` sans-IO plugin SPI, `fraktor-persistence-kernel` and `fraktor-persistence-typed-kernel` run classic and typed event sourcing on it, and `fraktor-persistence-domain` and `fraktor-persistence-typed-domain` hold the pure persistence domain rules.
- **Port and Adaptor with `no_std` kernels.** Kernels never call the standard library or an async runtime directly. They talk to the outside world through `*-port` traits, while `*-adaptor-std` and `fraktor-actor-adaptor-tokio` supply concrete host implementations. The final binary links one execution host.
- **Formal verification and static architecture gates.** State machines and concurrency protocols are specified in Quint (`.qnt`) and replayed against Rust through 1:1 model-based tests (MBT). Pure domain rules in `fraktor-actor-domain`, `fraktor-actor-typed-domain`, `fraktor-stream-domain`, `fraktor-remote-domain`, `fraktor-persistence-domain`, `fraktor-persistence-typed-domain`, `fraktor-cluster-domain`, `fraktor-distributed-data-domain`, `fraktor-cluster-sharding-domain`, `fraktor-config-domain`, `fraktor-coordination-domain`, and `fraktor-edge-domain` are verified in Lean 4 via Aeneas. `tools/syn-check` enforces structural rules including `package-cohesion` without suppressions, and daily `cargo-fuzz` targets in [fuzz/](fuzz/README.md) exercise untrusted-input parsers and codecs.
- **Apache Pekko v2.0.0 compatibility.** Runtime semantics follow Apache Pekko v2.0.0 (derived from Akka). Known differences are tracked in [docs/pekko-differences/](docs/pekko-differences/README.md), and test-suite parity is recorded per test class in [ledger/nodes.yaml](ledger/nodes.yaml).

## Quickstart

### Requirements

- Rust toolchain `1.100.1` pinned in [rust-toolchain.toml](rust-toolchain.toml), with minimum supported Rust version `1.95` declared in [Cargo.toml](Cargo.toml)
- Git

### Install

Add the dependencies to `Cargo.toml` from Git. The crates are not published to crates.io.

```toml
[dependencies]
fraktor-actor = { git = "https://github.com/fraktor-io/fraktor-rs" }
fraktor-actor-typed-kernel = { git = "https://github.com/fraktor-io/fraktor-rs" }
```

### Run

Create a binary crate with `cargo new`, add the dependencies above to `Cargo.toml`, replace `src/main.rs` with the program in [Usage](#usage), and run:

```sh
cargo run
```

The program prints:

```text
Hello, fraktor!
Greeting confirmed for fraktor.
```

The runtime also logs one timestamped `CoordinatedShutdown` INFO line when `system.terminate` starts the shutdown.

## Usage

Each typed actor declares the message type it accepts in `Behavior<T>` and is addressed through `ActorRef<T>`. The example below defines a `greeter` actor that replies to a typed `ActorRef<Greeted>`, spawns it and a `bot` actor inside the guardian with `Behaviors::setup`, sends a greeting through `ActorSystem::tell`, and terminates the system cleanly.

```rust
use std::sync::Arc;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  actor_system::ActorSystem,
  behavior::{Behavior, Behaviors},
};

struct Greet {
  whom: String,
  reply_to: ActorRef<Greeted>,
}

struct Greeted {
  whom: String,
}

fn greeter() -> Behavior<Greet> {
  Behaviors::receive_message(|msg: Greet| {
    println!("Hello, {}!", msg.whom);
    msg.reply_to.tell(Greeted { whom: msg.whom });
    Behaviors::same()
  })
}

fn main() {
  let guardian = Behaviors::setup(|ctx| {
    let greeter = ctx.spawn(greeter(), "greeter");
    let bot = ctx.spawn(
      Behaviors::receive_message(|msg: Greeted| {
        println!("Greeting confirmed for {}.", msg.whom);
        Behaviors::stopped()
      }),
      "bot",
    );

    Behaviors::receive_message(move |whom: String| {
      greeter.tell(Greet { whom, reply_to: bot.clone() });
      Behaviors::same()
    })
  });

  let mut system = ActorSystem::new(guardian, "hello", Arc::new(ChannelBoundary::new()));
  system.tell(String::from("fraktor"));
  system.run_until_idle();
  let _ = system.terminate();
  system.run_until_idle();
}
```

`ActorSystem::new` starts the system with the guardian behavior on `ChannelBoundary`. `system.tell` sends a message to the guardian, `system.run_until_idle` drives pending deliveries on the calling thread, and `system.terminate` shuts the system down.

## Crate layout

The library crates are under `crates/<group>/<role>` (for example, `fraktor-actor-typed-kernel` is in `crates/actor-typed/kernel`). The workspace also has the runnable `examples` member.

| Crate | Role | `std` |
|:---|:---|:---|
| `fraktor-actor-port` | Traits through which the actor kernel reaches its environment (execution host, clock, spawner, and related ports). | `no_std` |
| `fraktor-actor-domain` | Pure domain models and decision logic extracted from the actor kernel for Lean 4 / Aeneas verification. | `no_std` |
| `fraktor-actor-kernel` | Actor execution kernel written against `fraktor-actor-port`. | `no_std` |
| `fraktor-actor-typed-domain` | Pure domain models and decision logic extracted from the typed actor layer for Lean 4 / Aeneas verification. | `no_std` |
| `fraktor-actor-typed-kernel` | Typed actor layer (`Behavior`, `Behaviors`, `ActorContext`, `ActorSystem`, supervision, timers, stash) built on `fraktor-actor-kernel` and `fraktor-actor-port`. | `no_std` |
| `fraktor-actor-adaptor-std` | Standard library execution host and port adaptors for actors. | `std` |
| `fraktor-actor-adaptor-tokio` | Tokio runtime execution host and port adaptors for actors. | Tokio |
| `fraktor-actor-adaptor-wasm` | Single-threaded WebAssembly execution host for a browser or Node event loop. | Wasm |
| `fraktor-actor-adaptor-embassy` | Embassy single-executor execution host for Cortex-M microcontrollers. | `no_std` |
| `fraktor-actor` | Actor runtime bundle that assembles a system on `std`. Holds the `adaptor` module and exposes the `std`, `tokio`, `tracing`, `wasm`, and `embassy` features. | Optional |
| `fraktor-actor-typed` | Typed actor bundle. `TypedActorBundle` starts typed actor systems on `std` and, with the `tokio` feature, typed actors on Tokio. | Optional |
| `fraktor-stream-port` | Sans-IO port traits for the reactive stream kernel. | `no_std` |
| `fraktor-stream-domain` | Pure value objects and decision logic extracted from the stream kernel for Lean 4 / Aeneas verification. | `no_std` |
| `fraktor-stream-kernel` | Reactive stream execution kernel built on `no_std` + `alloc`. | `no_std` |
| `fraktor-stream-typed-kernel` | Typed stream materializer and typed actor interoperability. | `no_std` |
| `fraktor-stream-adaptor-std` | Standard library IO port adaptors for streams. | `std` |
| `fraktor-stream-adaptor-deflate` | Pure-Rust deflate and gzip codec adaptor for streams. | `no_std` |
| `fraktor-stream-adaptor-zstd` | Zstandard (`zstd`) codec adaptor for streams. | `std` |
| `fraktor-stream` | Reactive stream bundle wiring `std` and codec adaptors into the stream kernel. | `std` |
| `fraktor-stream-typed` | Typed stream bundle: `StreamTypedBundle` configures typed actor systems and creates their stream materializers. | `std` |
| `fraktor-remote-port` | Sans-IO port traits for the Artery remoting kernel. | `no_std` |
| `fraktor-remote-domain` | Pure domain models and decision logic extracted from the Artery remote kernel for Lean 4 / Aeneas verification. | `no_std` |
| `fraktor-remote-kernel` | Sans-IO Artery remoting kernel. | `no_std` (optional `std`) |
| `fraktor-remote-adaptor-std` | Standard library TCP, timer, clock, and flight recorder adaptors for remoting. | `std` |
| `fraktor-remote-adaptor-tokio` | Tokio TCP, timer, and clock adaptors for remoting. | Tokio |
| `fraktor-remote` | Remoting bundle. Provides `StdRemoteBundle` by default and also `TokioRemoteBundle` with the `tokio` feature. | Optional |
| `fraktor-persistence-port` | Sans-IO plugin SPI traits and plugin registry contracts for persistence. | `no_std` |
| `fraktor-persistence-domain` | Pure value objects and decision logic for classic persistence and persistence queries, verified in Lean 4 / Aeneas. | `no_std` |
| `fraktor-persistence-kernel` | Event sourcing recovery, delivery, and durable state logic, independent of any executor. | `no_std` |
| `fraktor-persistence-query` | Demand-driven persistence query sources. | `no_std` |
| `fraktor-persistence-adaptor-std` | Blocking I/O bridge and file-based journal, snapshot, and durable state stores. | `std` |
| `fraktor-persistence-adaptor-tokio` | Runs Tokio-backed journal and snapshot store plugins inside a Tokio runtime context. | Tokio |
| `fraktor-persistence` | Persistence bundle. `PersistenceBundle` creates file-based plugin settings and, with the `tokio` feature, Tokio-backed ones. | Optional |
| `fraktor-persistence-typed-domain` | Pure value objects and decision logic for typed event-sourced and durable-state behaviors, verified in Lean 4 / Aeneas. | `no_std` |
| `fraktor-persistence-typed-kernel` | Typed event sourcing (`EventSourcedBehavior`) for typed actors. | `no_std` |
| `fraktor-persistence-typed` | Typed persistence bundle. `PersistenceTypedBundle` registers a journal and a snapshot store and binds an `EventSourcedBehavior` to them. | Optional |
| `fraktor-config-domain` | Pure value objects and decision logic for HOCON literals and paths, verified in Lean 4 / Aeneas. | `no_std` |
| `fraktor-config-kernel` | HOCON and JSON parser with typed, path-based reads. | `no_std` |
| `fraktor-coordination-domain` | Pure decision logic for leases, verified in Lean 4 / Aeneas. | `no_std` |
| `fraktor-coordination` | Leases, which let at most one owner at a time hold a named resource. | `no_std` |
| `fraktor-cluster-domain` | Pure value objects and decision logic for cluster membership, verified in Lean 4 / Aeneas. The other cluster crates follow in [the port plan](docs/design/cluster-port-plan.md). | `no_std` |
| `fraktor-distributed-data-domain` | Pure replicated data types and decision logic for distributed data, verified in Lean 4 / Aeneas. The replicator follows. | `no_std` |
| `fraktor-cluster-sharding-domain` | Pure value objects and decision logic for cluster sharding (allocation, coordinator state, entity states), verified in Lean 4 / Aeneas. The other cluster crates follow in [the port plan](docs/design/cluster-port-plan.md). | `no_std` |
| `fraktor-edge-port` | Port traits for the link, codec, clock, and timer of edge sessions, plus wire frame types. | `no_std` |
| `fraktor-edge-domain` | Pure decision logic for edge sessions, sequences, credits, and offline queues, verified in Lean 4 / Aeneas. | `no_std` |
| `fraktor-edge-kernel` | Sans-IO `EdgeClientBridge` and `EdgeGatewayProxy`. | `no_std` |
| `fraktor-edge-adaptor-tokio` | Tokio gateway that stands for an edge device as an actor over TCP, TLS, or WebSocket. | Tokio |
| `fraktor-edge` | Edge bundle. `EdgeConfig` creates the entry points that the `client`, `gateway`, and `tokio` features select. | `no_std` (Tokio with `tokio`) |
| `fraktor-testkit` | Test actors and probes for testing code built on the classic actor kernel. | `std` |
| `fraktor-testkit-typed` | `BehaviorTestKit`, `ActorTestKit`, `TestProbe`, and `LoggingTestKit` for testing typed actors. | `std` |
| `fraktor-stream-testkit` | Stream test probes (`TestSubscriber`, `TestPublisher`, `TestSink`). | `std` |
| `fraktor-remote-testkit` | Deterministic fake clock, timer, and transport ports for testing remoting. | `std` |
| `fraktor-persistence-testkit` | In-memory plugins and fault injection for testing persistent actors. | `std` |
| `fraktor-persistence-tck` | Conformance suites (TCK) for third-party persistence plugins. | `std` |

**Port and Adaptor.** The kernels never call the standard library or an async runtime directly. They reach the outside world only through `*-port` traits, and `*-adaptor-std` or `fraktor-actor-adaptor-tokio` supplies those traits for a concrete environment. The final binary links one execution host. Because the actor kernel depends on `fraktor-actor-port` alone, the same kernel code builds for a standard-library host and for an embedded target such as `thumbv7em-none-eabihf`. The execution host also supplies the randomness each actor system draws its uid from (`ExecutionHost::random_u64`), so an environment without `std` needs an adaptor that reads the platform's randomness. The `wasm` and `embassy` features of `fraktor-actor` link such an adaptor. On Embassy, the application first installs its entropy source with `EmbassyExecutionHost::set_random_provider`. A bundle built without `std` and without either feature links a stand-in host that panics when a system is created.

The bundle `fraktor-actor` enables the `std` feature by default and also offers `tokio`, `tracing`, `wasm`, and `embassy`. Convenience re-exports for users will be settled before the first release, so import types from their defining crates as shown above.

### Migrating to the split actor kernel

- If you match type names in logs or `Message::payload_type_name()`, update the prefix for kernel and ask types to `fraktor_actor_kernel::kernel::`. Import kernel types from `fraktor_actor_kernel`, for example `use fraktor_actor_kernel::kernel::pattern::AskFuture;`.
- The `fraktor-actor` bundle registers the execution host for you. If you [provide your own host](website/docs/common/architecture.md), register it once with `define_execution_host!(Host)`.

## Verification and CI

- **Quint and 1:1 MBT.** Behavioral protocols are specified in Quint (`.qnt`) and verified against the real Rust execution paths through model-based replay tests with negative controls. See [Testing and Verification](docs/guides/testing-and-verification.md).
- **Lean 4 and Aeneas.** Pure decision logic across the domain crates (`fraktor-actor-domain`, `fraktor-actor-typed-domain`, `fraktor-stream-domain`, `fraktor-remote-domain`, `fraktor-persistence-domain`, `fraktor-persistence-typed-domain`, `fraktor-cluster-domain`, `fraktor-distributed-data-domain`, `fraktor-cluster-sharding-domain`, `fraktor-config-domain`, `fraktor-coordination-domain`, and `fraktor-edge-domain`) is extracted to Lean 4 via Charon and Aeneas (`tools/lean/targets/`). See [Lean 4 and Aeneas](docs/guides/lean-aeneas.md).
- **Static structural checks.** [tools/syn-check](tools/syn-check/README.md) runs on the stable toolchain to enforce `type-per-file`, `module-wiring`, `port-adaptor-boundary`, `cfg-std-forbid`, `lock-callback`, `tell-self-sender`, `inline-qualified-path`, and `package-cohesion` (`tools/syn-check/cohesion.lock`) with zero suppression comments.
- **Nightly fuzzing.** A separate `cargo-fuzz` workspace in [fuzz/](fuzz/README.md) runs daily against remote framing/protobuf decoders, actor path and `ByteString` parsers, and stream JSON framing and deflate/gzip decoders.

## Documentation

- Documentation: [website/docs/index.md](website/docs/index.md)
- [Repository rules and verification records](docs/README.md)
- Release notes: no product release has been made yet; see the [release policy](docs/guides/releasing.md)
- Developer guides (porting, coding rules, testing, Quint/MBT, Lean 4/Aeneas, GitHub workflow): [docs/guides/README.md](docs/guides/README.md)
- Security guidance: [website/docs/user/security.md](website/docs/user/security.md)
- Runnable examples: [examples/README.md](examples/README.md)
- Differences from Pekko v2.0.0: [docs/pekko-differences/](docs/pekko-differences/README.md)
- Structural checker (`syn-check`): [tools/syn-check/README.md](tools/syn-check/README.md)
- Fuzz targets: [fuzz/README.md](fuzz/README.md)
- Subsystem design plans: [actor-typed](docs/design/actor-typed-plan.md), [stream](docs/design/stream-port-plan.md), [remote](docs/design/remote-port-plan.md), [cluster](docs/design/cluster-port-plan.md)
- Progress ledger: [ledger/README.md](ledger/README.md)
- Build and check rules: [AGENTS.md](AGENTS.md)

## Getting help

- Issues: https://github.com/fraktor-io/fraktor-rs/issues
- Before reporting a difference from Pekko, check [docs/pekko-differences/](docs/pekko-differences/README.md). If it is already listed, the tracking issue is written there.

## Contributing

[CONTRIBUTING.md](CONTRIBUTING.md) explains how to set up the repository, check a change, and open a pull request. Everyone who takes part follows the [Code of Conduct](CODE_OF_CONDUCT.md). Report vulnerabilities privately as [SECURITY.md](SECURITY.md) describes. [ACCESSIBILITY.md](ACCESSIBILITY.md) covers accessibility support, known limitations, and how to report a barrier.

[AGENTS.md](AGENTS.md) carries the rules every change follows, and its table pairs each rule with the local command that checks it. Pekko v2.0.0 semantics come first, and a test comes before the implementation of each case.

## Acknowledgements

This project builds on the design and semantics of [Apache Pekko](https://pekko.apache.org/) and the Akka project from which Pekko derives. We are grateful to the Apache Pekko community and its contributors.

We use Pekko under the [Apache License, Version 2.0](https://www.apache.org/licenses/LICENSE-2.0) and reproduce the notices the license requires. The complete notices, including those of the projects Pekko itself builds on, are in [NOTICE](NOTICE).

fraktor-rs is an independent project. It is not an Apache Software Foundation project, it is not endorsed by the Apache Pekko community, and the name and logo of Apache Pekko belong to their owners and are not used as the name of this project.

## License

Apache-2.0. See [LICENSE-APACHE](LICENSE-APACHE). Each source file states its license in the `SPDX-License-Identifier` header at the top of the file, and the notices required for files derived from Apache Pekko (and Akka) are in [NOTICE](NOTICE).
