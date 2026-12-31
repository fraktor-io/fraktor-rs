<p align="center">
  <img src="docs/assets/logo.png" alt="fraktor-rs logo" width="180" />
</p>

# fraktor-rs

A typed-first actor, reactive stream, remoting, persistence, configuration, coordination, edge, and planned clustering runtime for Rust. It pairs `no_std` kernels and a Port and Adaptor architecture with formal verification in Quint, model-based testing (MBT), and Lean 4.

English | [日本語](README.ja.md) · [Documentation Site](https://docs.fraktor.io/)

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

> **Development in progress.** The crates are not on crates.io yet (every crate has `publish = false`). The `*-domain`, `*-port`, and `*-kernel` crates build without `std` (checked against `thumbv7em-none-eabihf` in CI for the actor stack). Cluster, Cluster Sharding, and Distributed Data currently provide their pure `no_std` domain models, with runtime crates planned. See the [Crate status matrix](https://docs.fraktor.io/common/crate-status-matrix/) for current crate-level status.

## Highlights

- **Typed-first and classic actors.** `crates/actor` and `crates/actor-typed` pair a `no_std` actor kernel with compile-time message protocols (`Behavior<T>`, `Behaviors`, `ActorRef<T>`), supervision, timers, stash, and host adaptors for `std`, Tokio, WebAssembly, and Embassy.
- **Reactive streams.** `crates/stream` and `crates/stream-typed` provide a `no_std` reactive stream execution kernel, typed materialization, `std`/Tokio I/O adaptors, deflate/gzip and zstd codecs, and deterministic stream test probes.
- **Sans-IO remoting and edge connectivity.** `crates/remote` implements sans-IO Artery remoting with `std`/Tokio adaptors and deterministic fakes in `crates/remote-testkit`. `crates/edge` adds a `no_std` edge client bridge and a Tokio TCP/TLS/WebSocket gateway proxy.
- **Persistence and event sourcing.** `crates/persistence`, `crates/persistence-typed`, `crates/persistence-query`, `crates/persistence-testkit`, and `crates/persistence-tck` define a `no_std` sans-IO plugin SPI, classic and typed event sourcing, demand-driven query sources, in-memory test plugins, and reusable plugin conformance suites (TCK).
- **Configuration and coordination.** HOCON and JSON settings are read with the `no_std` [`fraktor-config-*`](https://github.com/fraktor-io/config-rs) crates, which are developed in their own repository. `crates/coordination` provides lease-based coordination so at most one owner holds a named resource at a time.
- **Cluster roadmap (domain layer in progress).** `crates/cluster`, `crates/cluster-sharding`, and `crates/distributed-data` already host the pure `no_std` membership, sharding, and CRDT domain models; runtime and networking crates are planned next.
- **Formal verification and static architecture gates.** Protocols are specified in Quint (`.qnt`) and replayed against Rust through 1:1 model-based tests (MBT). Pure domain logic across all 12 `*-domain` crates is verified in Lean 4 via Aeneas. `tools/syn-check` enforces structural rules without suppressions, and daily `cargo-fuzz` targets in [fuzz/](fuzz/README.md) exercise untrusted-input parsers and codecs.

## Quickstart

### Requirements

- Rust toolchain `1.100.1` pinned in [rust-toolchain.toml](rust-toolchain.toml), with minimum supported Rust version `1.95` declared in [Cargo.toml](Cargo.toml)
- Git

### Install

Add the dependencies to `Cargo.toml` from Git. The crates are not published to crates.io.

```toml
[dependencies]
fraktor-actor-typed = { git = "https://github.com/fraktor-io/fraktor-rs" }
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

The runtime may also log one timestamped `CoordinatedShutdown` INFO line when the guardian stops and triggers shutdown.

## Usage

Each typed actor declares the message type it accepts in `Behavior<T>` and is addressed through `ActorRef<T>`. The example below defines a `greeter` actor that replies to a typed `ActorRef<Greeted>`, spawns it and a `bot` actor inside the guardian with `Behaviors::setup`, watches `bot` so the guardian stops once the reply arrives, and starts the system with `ActorSystem::create`.

```rust
use std::{error::Error, time::Duration};

use fraktor_actor_typed as _;
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  actor_system::ActorSystem,
  behavior::{Behavior, Behaviors, Signal},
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

fn guardian() -> Behavior<String> {
  Behaviors::setup(|ctx| {
    let greeter = ctx.spawn(greeter(), "greeter");
    let bot = ctx.spawn(
      Behaviors::receive_message(|msg: Greeted| {
        println!("Greeting confirmed for {}.", msg.whom);
        Behaviors::stopped()
      }),
      "bot",
    );
    ctx.watch(&bot);

    Behaviors::receive_with_signal(
      move |_ctx, whom: String| {
        greeter.tell(Greet { whom, reply_to: bot.clone() });
        Behaviors::same()
      },
      |_ctx, signal| match signal {
        Signal::Terminated(_) => Behaviors::stopped(),
        _ => Behaviors::unhandled(),
      },
    )
  })
}

fn main() -> Result<(), Box<dyn Error>> {
  let system = ActorSystem::create(guardian(), "hello")?;
  system.tell(String::from("fraktor"));
  system.when_terminated().try_await_result(Duration::from_secs(5))?;
  Ok(())
}
```

`use fraktor_actor_typed as _;` links the default `std` runtime and execution host, and `ActorSystem::create` starts the system on its background thread pool without manual driving. `system.tell` sends a message to the guardian, and `system.when_terminated().try_await_result(...)` waits for shutdown to finish.

### Run the same guardian on Tokio

Add `fraktor-actor = { git = "https://github.com/fraktor-io/fraktor-rs", features = ["tokio"] }` and `tokio = { version = "1", features = ["macros", "rt-multi-thread"] }` to `Cargo.toml`, then pass `TokioRuntimeSetup::try_current()?` to `ActorSystem::create_with_setup`:

```rust
use std::error::Error;

use fraktor_actor::adaptor::TokioRuntimeSetup;
use fraktor_actor_typed_kernel::actor_system::ActorSystem;

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
  let system = ActorSystem::create_with_setup(guardian(), "hello", TokioRuntimeSetup::try_current()?)?;
  system.tell(String::from("fraktor"));
  system.when_terminated().await;
  Ok(())
}
```

To run the same guardian on other runtimes (`ManualRuntimeSetup`, `EmbassyRuntimeSetup`, `WasmRuntimeSetup`, or `BoundaryRuntimeSetup`), see the [Guides](website/docs/user/guides.md).

## Crate groups

Library crates live at `crates/<group>/<role>` (for example, `crates/actor-typed/kernel` holds `fraktor-actor-typed-kernel`), alongside the runnable `examples` member. Browse each group README below for its child crates, or read the [Overview](https://docs.fraktor.io/common/overview/), [Architecture](https://docs.fraktor.io/common/architecture/), and auto-generated [Crate status matrix](https://docs.fraktor.io/common/crate-status-matrix/) on `docs.fraktor.io`.

| Group | Focus | Roles present |
| :--- | :--- | :--- |
| [actor](crates/actor/README.md) | Classic `no_std` actor kernel, ports, domain, host adaptors (`std`, Tokio, Wasm, Embassy), and bundle | `domain`, `port`, `kernel`, `adaptor-*`, `bundle` |
| [actor-typed](crates/actor-typed/README.md) | Typed actors (`Behavior<T>`, `ActorRef<T>`) on the actor kernel | `domain`, `kernel`, `bundle` |
| [actor-testkit](crates/actor-testkit/README.md) | Test probes and actors for classic actors | `bundle` |
| [actor-testkit-typed](crates/actor-testkit-typed/README.md) | `BehaviorTestKit`, `ActorTestKit`, and typed test probes | `bundle` |
| [stream](crates/stream/README.md) | Reactive stream kernel, ports, domain, I/O and codec adaptors (`std`, Tokio, deflate, zstd), and bundle | `domain`, `port`, `kernel`, `adaptor-*`, `bundle` |
| [stream-typed](crates/stream-typed/README.md) | Typed stream materialization and actor interop | `kernel`, `bundle` |
| [stream-testkit](crates/stream-testkit/README.md) | Stream test probes (`TestSubscriber`, `TestPublisher`, `TestSink`) | `bundle` |
| [remote](crates/remote/README.md) | Sans-IO Artery remoting kernel, ports, domain, `std`/Tokio adaptors, and bundle | `domain`, `port`, `kernel`, `adaptor-*`, `bundle` |
| [remote-testkit](crates/remote-testkit/README.md) | Deterministic fake clock, timer, and transport ports for remoting tests | `bundle` |
| [persistence](crates/persistence/README.md) | Sans-IO plugin SPI, classic event sourcing kernel, domain, `std`/Tokio adaptors, and bundle | `domain`, `port`, `kernel`, `adaptor-*`, `bundle` |
| [persistence-typed](crates/persistence-typed/README.md) | Typed event sourcing with move-only state and events | `domain`, `kernel`, `bundle` |
| [persistence-query](crates/persistence-query/README.md) | Demand-driven persistence query sources | `bundle` |
| [persistence-testkit](crates/persistence-testkit/README.md) | In-memory persistence plugins and fault-injection hooks | `bundle` |
| [persistence-tck](crates/persistence-tck/README.md) | Reusable conformance suites (TCK) for third-party persistence plugins | `bundle` |
| [coordination](crates/coordination/README.md) | Leases ensuring at most one owner per named resource | `domain`, `bundle` |
| [edge](crates/edge/README.md) | `no_std` edge client bridge and Tokio TCP/TLS/WebSocket gateway proxy | `domain`, `port`, `kernel`, `adaptor-tokio`, `bundle` |
| [cluster](crates/cluster/README.md) | Cluster membership value objects and decision logic (runtime crates planned) | `domain` |
| [cluster-sharding](crates/cluster-sharding/README.md) | Cluster sharding allocation and entity state logic (runtime crates planned) | `domain` |
| [distributed-data](crates/distributed-data/README.md) | Replicated data types (CRDTs) and merge logic (replicator planned) | `domain` |

**Port and Adaptor.** Kernels never call `std` or an async runtime directly; they talk to their environment through `*-port` traits while `*-adaptor-*` crates supply concrete hosts (`std`, Tokio, Wasm, Embassy). The final binary links one execution host. See [Architecture](https://docs.fraktor.io/common/architecture/) for dependency rules and custom-host registration (`define_execution_host!(Host)`).

## Verification and CI

- **Quint and 1:1 MBT.** Behavioral protocols are specified in Quint (`.qnt`) and verified against real Rust execution paths through model-based replay tests with negative controls. See [Testing and Verification](docs/guides/testing-and-verification.md).
- **Lean 4 and Aeneas.** Pure decision logic across the 12 `*-domain` crates is extracted to Lean 4 via Charon and Aeneas (`tools/lean/targets/`). See [Lean 4 and Aeneas](docs/guides/lean-aeneas.md).
- **Static structural checks.** [tools/syn-check](tools/syn-check/README.md) runs on the stable toolchain to enforce `type-per-file`, `module-wiring`, `port-adaptor-boundary`, `cfg-std-forbid`, `lock-callback`, `tell-self-sender`, `inline-qualified-path`, and `package-cohesion` (`tools/syn-check/cohesion.lock`) with zero suppression comments.
- **Nightly fuzzing.** A separate `cargo-fuzz` workspace in [fuzz/](fuzz/README.md) runs daily against untrusted-input parsers, framing, and codecs.

## Documentation

- Documentation site: https://docs.fraktor.io/ (source in [website/docs/index.md](website/docs/index.md))
- Crate status matrix: https://docs.fraktor.io/common/crate-status-matrix/
- [Repository rules and verification records](docs/README.md)
- Release notes: see the [release policy](docs/guides/releasing.md)
- Developer guides (porting, coding rules, testing, Quint/MBT, Lean 4/Aeneas, GitHub workflow): [docs/guides/README.md](docs/guides/README.md)
- Security guidance: [website/docs/user/security.md](website/docs/user/security.md)
- Runnable examples: [examples/README.md](examples/README.md)
- Semantic differences log: [docs/pekko-differences/](docs/pekko-differences/README.md)
- Structural checker (`syn-check`): [tools/syn-check/README.md](tools/syn-check/README.md)
- Fuzz targets: [fuzz/README.md](fuzz/README.md)
- Subsystem design plans: [actor-typed](docs/design/actor-typed-plan.md), [stream](docs/design/stream-port-plan.md), [remote](docs/design/remote-port-plan.md), [config](docs/design/config-hocon-architecture.md), [cluster](docs/design/cluster-port-plan.md)
- Progress ledger: [ledger/README.md](ledger/README.md)
- Build and check rules: [AGENTS.md](AGENTS.md)

## Getting help

- Issues: https://github.com/fraktor-io/fraktor-rs/issues
- Before reporting a behavioral difference, check [docs/pekko-differences/](docs/pekko-differences/README.md). If it is already listed, the tracking issue is written there.

## Contributing

[CONTRIBUTING.md](CONTRIBUTING.md) explains how to set up the repository, check a change, and open a pull request. Everyone who takes part follows the [Code of Conduct](CODE_OF_CONDUCT.md). Report vulnerabilities privately as [SECURITY.md](SECURITY.md) describes. [ACCESSIBILITY.md](ACCESSIBILITY.md) covers accessibility support, known limitations, and how to report a barrier.

[AGENTS.md](AGENTS.md) carries the rules every change follows, and its table pairs each rule with the local command that checks it.

## Acknowledgements

This project builds on the design and semantics of [Apache Pekko](https://pekko.apache.org/) and the Akka project from which Pekko derives. We are grateful to the Apache Pekko community and its contributors.

We use Pekko under the [Apache License, Version 2.0](https://www.apache.org/licenses/LICENSE-2.0) and reproduce the notices the license requires. The complete notices, including those of the projects Pekko itself builds on, are in [NOTICE](NOTICE).

fraktor-rs is an independent project. It is not an Apache Software Foundation project, it is not endorsed by the Apache Pekko community, and the name and logo of Apache Pekko belong to their owners and are not used as the name of this project.

## License

Apache-2.0. See [LICENSE-APACHE](LICENSE-APACHE). Each source file states its license in the `SPDX-License-Identifier` header at the top of the file, and the notices required for files derived from Apache Pekko (and Akka) are in [NOTICE](NOTICE).
