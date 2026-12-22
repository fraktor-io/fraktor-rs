# fraktor-rs

A typed-first actor, stream, remoting, and persistence runtime for Rust. It pairs `no_std` kernels and a Port and Adaptor architecture with formal verification in Quint, model-based testing (MBT), and Lean 4.

English | [日本語](README.ja.md)

**Project status** · Main Smoke runs on every push to `main`. See [Main PR CI](https://github.com/fraktor-io/fraktor-rs/actions/workflows/main-pr-ci.yml?query=event%3Apull_request) for pull request checks.

| Category | Badges |
| --- | --- |
| **CI** | [![Main Smoke](https://github.com/fraktor-io/fraktor-rs/actions/workflows/main-smoke.yml/badge.svg?branch=main&event=push)](https://github.com/fraktor-io/fraktor-rs/actions/workflows/main-smoke.yml?query=branch%3Amain+event%3Apush) |
| **Rust / Toolchain** | [![MSRV: 1.95](https://img.shields.io/badge/MSRV-1.95-orange.svg)](Cargo.toml) [![no_std](https://img.shields.io/badge/no__std-kernel-lightgrey.svg)](https://doc.rust-lang.org/reference/names/preludes.html#the-no_std-attribute) |
| **Reviews** | [![CodeRabbit Pull Request Reviews](https://img.shields.io/coderabbit/prs/github/fraktor-io/fraktor-rs?utm_source=oss&utm_medium=github&utm_campaign=fraktor-io%2Ffraktor-rs&labelColor=171717&color=FF570A&link=https%3A%2F%2Fcoderabbit.ai&label=CodeRabbit+Reviews)](https://coderabbit.ai) [![Sourcery](https://img.shields.io/badge/Sourcery-enabled-brightgreen)](https://sourcery.ai) |
| **Quality & Metrics** | [![SonarQube Cloud Quality Gate](https://sonarcloud.io/api/project_badges/measure?project=fraktor-io_fraktor-rs&metric=alert_status)](https://sonarcloud.io/dashboard?id=fraktor-io_fraktor-rs) [![Coverage](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/fraktor-io/fraktor-rs/badges/coverage.json)](https://github.com/fraktor-io/fraktor-rs/actions/workflows/linux-coverage.yml) [![Lines of code](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/fraktor-io/fraktor-rs/badges/loc.json)](https://github.com/fraktor-io/fraktor-rs/actions/workflows/line-count.yml) [![Rust lines of code](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/fraktor-io/fraktor-rs/badges/loc-rust.json)](https://github.com/fraktor-io/fraktor-rs/actions/workflows/line-count.yml) [![CodSpeed](https://img.shields.io/endpoint?url=https://codspeed.io/badge.json)](https://app.codspeed.io/fraktor-io/fraktor-rs?utm_source=badge) |
| **Security & Dependencies** | [![Renovate](https://img.shields.io/badge/renovate-enabled-brightgreen.svg)](https://renovatebot.com) [![Dependabot Alerts](https://img.shields.io/badge/dependabot-alerts-025e8c.svg)](https://github.com/fraktor-io/fraktor-rs/security/dependabot) |
| **License** | [![License: Apache-2.0](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE-APACHE) |

**Hourly and manual runs on main** · These badges combine hourly runs started by Heavy Dispatch with manual runs, including partial checks. After Main Smoke finishes, Heavy Dispatch checks whether the hourly runs are due.

| Category | Badges |
| --- | --- |
| **CI** | [![CI](https://github.com/fraktor-io/fraktor-rs/actions/workflows/ci.yml/badge.svg?branch=main&event=workflow_dispatch)](https://github.com/fraktor-io/fraktor-rs/actions/workflows/ci.yml?query=branch%3Amain+event%3Aworkflow_dispatch) [![Heavy Dispatch after Main Smoke](https://github.com/fraktor-io/fraktor-rs/actions/workflows/heavy-dispatch.yml/badge.svg?branch=main&event=workflow_run)](https://github.com/fraktor-io/fraktor-rs/actions/workflows/heavy-dispatch.yml?query=branch%3Amain+event%3Aworkflow_run) |
| **Formal Verification** | [![Quint Verify](https://github.com/fraktor-io/fraktor-rs/actions/workflows/quint-verify.yml/badge.svg?branch=main&event=workflow_dispatch)](https://github.com/fraktor-io/fraktor-rs/actions/workflows/quint-verify.yml?query=branch%3Amain+event%3Aworkflow_dispatch) [![Lean Verify](https://github.com/fraktor-io/fraktor-rs/actions/workflows/lean-verify.yml/badge.svg?branch=main&event=workflow_dispatch)](https://github.com/fraktor-io/fraktor-rs/actions/workflows/lean-verify.yml?query=branch%3Amain+event%3Aworkflow_dispatch) |

**Scheduled runs on main** · Each badge links to all scheduled runs of one workflow.

| Category | Badges |
| --- | --- |
| **CI** | [![CI](https://github.com/fraktor-io/fraktor-rs/actions/workflows/ci.yml/badge.svg?branch=main&event=schedule)](https://github.com/fraktor-io/fraktor-rs/actions/workflows/ci.yml?query=branch%3Amain+event%3Aschedule) [![Heavy Dispatch](https://github.com/fraktor-io/fraktor-rs/actions/workflows/heavy-dispatch.yml/badge.svg?branch=main&event=schedule)](https://github.com/fraktor-io/fraktor-rs/actions/workflows/heavy-dispatch.yml?query=branch%3Amain+event%3Aschedule) [![Ignored tests](https://github.com/fraktor-io/fraktor-rs/actions/workflows/ignored-tests.yml/badge.svg?branch=main&event=schedule)](https://github.com/fraktor-io/fraktor-rs/actions/workflows/ignored-tests.yml?query=branch%3Amain+event%3Aschedule) [![Fuzz](https://github.com/fraktor-io/fraktor-rs/actions/workflows/fuzz.yml/badge.svg?branch=main&event=schedule)](https://github.com/fraktor-io/fraktor-rs/actions/workflows/fuzz.yml?query=branch%3Amain+event%3Aschedule) [![PR Readiness](https://github.com/fraktor-io/fraktor-rs/actions/workflows/pr-readiness.yml/badge.svg?branch=main&event=schedule)](https://github.com/fraktor-io/fraktor-rs/actions/workflows/pr-readiness.yml?query=branch%3Amain+event%3Aschedule) [![Labeler](https://github.com/fraktor-io/fraktor-rs/actions/workflows/labeler.yml/badge.svg?branch=main&event=schedule)](https://github.com/fraktor-io/fraktor-rs/actions/workflows/labeler.yml?query=branch%3Amain+event%3Aschedule) |
| **Formal Verification** | [![Quint Verify](https://github.com/fraktor-io/fraktor-rs/actions/workflows/quint-verify.yml/badge.svg?branch=main&event=schedule)](https://github.com/fraktor-io/fraktor-rs/actions/workflows/quint-verify.yml?query=branch%3Amain+event%3Aschedule) [![Lean Verify](https://github.com/fraktor-io/fraktor-rs/actions/workflows/lean-verify.yml/badge.svg?branch=main&event=schedule)](https://github.com/fraktor-io/fraktor-rs/actions/workflows/lean-verify.yml?query=branch%3Amain+event%3Aschedule) [![Requirements trace daily](https://github.com/fraktor-io/fraktor-rs/actions/workflows/requirements-trace-daily.yml/badge.svg?branch=main&event=schedule)](https://github.com/fraktor-io/fraktor-rs/actions/workflows/requirements-trace-daily.yml?query=branch%3Amain+event%3Aschedule) [![Spec port gaps](https://github.com/fraktor-io/fraktor-rs/actions/workflows/spec-port-gaps.yml/badge.svg?branch=main&event=schedule)](https://github.com/fraktor-io/fraktor-rs/actions/workflows/spec-port-gaps.yml?query=branch%3Amain+event%3Aschedule) |
| **Quality & Metrics** | [![SonarQube Cloud](https://github.com/fraktor-io/fraktor-rs/actions/workflows/sonarqube-cloud.yml/badge.svg?branch=main&event=schedule)](https://github.com/fraktor-io/fraktor-rs/actions/workflows/sonarqube-cloud.yml?query=branch%3Amain+event%3Aschedule) [![Linux line coverage](https://github.com/fraktor-io/fraktor-rs/actions/workflows/linux-coverage.yml/badge.svg?branch=main&event=schedule)](https://github.com/fraktor-io/fraktor-rs/actions/workflows/linux-coverage.yml?query=branch%3Amain+event%3Aschedule) [![Line count](https://github.com/fraktor-io/fraktor-rs/actions/workflows/line-count.yml/badge.svg?branch=main&event=schedule)](https://github.com/fraktor-io/fraktor-rs/actions/workflows/line-count.yml?query=branch%3Amain+event%3Aschedule) [![CodSpeed](https://github.com/fraktor-io/fraktor-rs/actions/workflows/codspeed.yml/badge.svg?branch=main&event=schedule)](https://github.com/fraktor-io/fraktor-rs/actions/workflows/codspeed.yml?query=branch%3Amain+event%3Aschedule) [![Actor Compare Benchmarks](https://github.com/fraktor-io/fraktor-rs/actions/workflows/bench-actor-compare.yml/badge.svg?branch=main&event=schedule)](https://github.com/fraktor-io/fraktor-rs/actions/workflows/bench-actor-compare.yml?query=branch%3Amain+event%3Aschedule) |
| **Security & Dependencies** | [![Trivy](https://img.shields.io/github/actions/workflow/status/fraktor-io/fraktor-rs/security.yml?branch=main&event=schedule&label=Trivy)](https://github.com/fraktor-io/fraktor-rs/actions/workflows/security.yml?query=branch%3Amain+event%3Aschedule) [![CodeQL](https://github.com/fraktor-io/fraktor-rs/actions/workflows/codeql.yml/badge.svg?branch=main&event=schedule)](https://github.com/fraktor-io/fraktor-rs/actions/workflows/codeql.yml?query=branch%3Amain+event%3Aschedule) [![Scorecard](https://github.com/fraktor-io/fraktor-rs/actions/workflows/scorecard.yml/badge.svg?branch=main&event=schedule)](https://github.com/fraktor-io/fraktor-rs/actions/workflows/scorecard.yml?query=branch%3Amain+event%3Aschedule) |

Trivy also runs on non-draft pull requests; its badge reflects the overall result of the Security workflow on scheduled `main` runs. The hourly schedule for Heavy Dispatch acts as a backup, and Scorecard displays `no status` until its first weekly scheduled run completes.

> **Development in progress.** The crates are not on crates.io yet (every crate has `publish = false`). The actor, stream, remote, and persistence kernels and domain crates build without `std` (checked against `thumbv7em-none-eabihf` in CI for the actor stack). Behavior aligns with [Apache Pekko](https://pekko.apache.org/) v2.0.0, with remaining differences tracked in [docs/pekko-differences/](docs/pekko-differences/README.md).

## Highlights

- **Typed-first actor model.** `fraktor-actor-typed` models actors with `Behavior<T>`, `Behaviors`, and `ActorRef<T>` so message protocols are checked at compile time. Supervision, timers, and stash live in the same `no_std` typed layer.
- **Reactive stream runtime.** `fraktor-stream-kernel` provides a `no_std` reactive stream execution kernel with `fraktor-stream-typed` for typed materialization, `fraktor-stream-adaptor-deflate` and `fraktor-stream-adaptor-zstd` for compression codecs, `fraktor-stream` as the `std` bundle, and `fraktor-stream-testkit` for stream probes.
- **Sans-IO remoting and persistence foundations.** `fraktor-remote-kernel`, `fraktor-remote-port`, and `fraktor-remote-adaptor-std` implement Artery remoting with deterministic fakes in `fraktor-remote-testkit`. `fraktor-persistence-port` and `fraktor-persistence-domain` define the `no_std` sans-IO plugin SPI and pure persistence domain rules.
- **Port and Adaptor with `no_std` kernels.** Kernels never call the standard library or an async runtime directly. They talk to the outside world through `*-port` traits, while `*-adaptor-std` and `fraktor-actor-adaptor-tokio` supply concrete host implementations. The final binary links one execution host.
- **Formal verification and static architecture gates.** State machines and concurrency protocols are specified in Quint (`.qnt`) and replayed against Rust through 1:1 model-based tests (MBT). Pure domain rules in `fraktor-actor-kernel-domain`, `fraktor-actor-typed-domain`, `fraktor-stream-kernel-domain`, `fraktor-remote-kernel-domain`, and `fraktor-persistence-domain` are verified in Lean 4 via Aeneas. `tools/syn-check` enforces structural rules including `package-cohesion` without suppressions, and daily `cargo-fuzz` targets in [fuzz/](fuzz/README.md) exercise untrusted-input parsers and codecs.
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
fraktor-actor-typed = { git = "https://github.com/fraktor-io/fraktor-rs" }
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

## Usage

Each typed actor declares the message type it accepts in `Behavior<T>` and is addressed through `ActorRef<T>`. The example below defines a `greeter` actor that replies to a typed `ActorRef<Greeted>`, spawns it and a `bot` actor inside the guardian with `Behaviors::setup`, sends a greeting through `ActorSystem::tell`, and terminates the system cleanly.

```rust
use std::sync::Arc;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_typed::{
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

### Running actors on several threads

By default the thread that calls `run_until_idle` runs every actor in turn. Pass `std_threaded_setup()` to run the actors of the default dispatcher on a pool of threads, sized as in Pekko v2.0.0:

```rust
use std::{sync::Arc, time::Duration};

use fraktor_actor::adaptor::{std_threaded_setup, ChannelBoundary};
use fraktor_actor_typed::{actor_system::ActorSystem, behavior::Behaviors};

fn main() {
  let guardian = Behaviors::receive_message(|name: String| {
    println!("Hello, {name}!");
    Behaviors::stopped()
  });

  let system = ActorSystem::with_setup(guardian, "hello", Arc::new(ChannelBoundary::new()), std_threaded_setup());
  system.tell(String::from("fraktor"));
  system.when_terminated().await_result(Duration::from_secs(10)).expect("the system ends normally");
}
```

- **When to use it:** many actors have work at the same time. Stay with the calling thread for tests that need one fixed order, and for programs whose actors only take turns.
- **Waiting for the end:** nothing has to drive the system, and `run_until_idle` does not wait for these actors. Wait on `when_terminated()`. Here the system ends because its guardian stops; otherwise call `terminate()` once the work is done. Dropping the system also starts its end.
- **Order:** one actor still handles one message at a time, and messages from one sender to one receiver stay in order. The order between different actors is not fixed.
- **More dispatchers:** a setup holds one `Dispatchers`, so adding another with `with_setup` replaces the registration and the actors go back to the calling thread. Extend the one the setup holds, as the documentation of `std_threaded_setup` shows.
- **Tokio:** `spawn_system` takes the same setup. The actors then run on this pool, not on the Tokio workers.

## Crate layout

The workspace contains 26 library crates under `crates/` (plus the runnable `examples` member).

| Crate | Role | `std` |
|:---|:---|:---|
| `fraktor-actor-port` | Traits through which the actor kernel reaches its environment (execution host, clock, spawner, and related ports). | `no_std` |
| `fraktor-actor-kernel-domain` | Pure domain models and decision logic extracted from the actor kernel for Lean 4 / Aeneas verification. | `no_std` |
| `fraktor-actor-kernel` | Actor execution kernel written against `fraktor-actor-port`. | `no_std` |
| `fraktor-actor-typed-domain` | Pure domain models and decision logic extracted from the typed actor layer for Lean 4 / Aeneas verification. | `no_std` |
| `fraktor-actor-typed` | Typed actor layer (`Behavior`, `Behaviors`, `ActorContext`, `ActorSystem`, supervision, timers, stash) built on `fraktor-actor-kernel` and `fraktor-actor-port`. | `no_std` |
| `fraktor-actor-adaptor-std` | Standard library execution host and port adaptors for actors. | `std` |
| `fraktor-actor-adaptor-tokio` | Tokio runtime execution host and port adaptors for actors. | Tokio |
| `fraktor-actor` | Actor runtime bundle that assembles a system on `std`. Holds the `adaptor` module and exposes the `std`, `tokio`, and `tracing` features. | Optional |
| `fraktor-stream-port` | Sans-IO port traits for the reactive stream kernel. | `no_std` |
| `fraktor-stream-kernel-domain` | Pure value objects and decision logic extracted from the stream kernel for Lean 4 / Aeneas verification. | `no_std` |
| `fraktor-stream-kernel` | Reactive stream execution kernel built on `no_std` + `alloc`. | `no_std` |
| `fraktor-stream-typed` | Typed stream materializer and typed actor interoperability. | `no_std` |
| `fraktor-stream-adaptor-std` | Standard library IO port adaptors for streams. | `std` |
| `fraktor-stream-adaptor-deflate` | Pure-Rust deflate and gzip codec adaptor for streams. | `no_std` |
| `fraktor-stream-adaptor-zstd` | Zstandard (`zstd`) codec adaptor for streams. | `std` |
| `fraktor-stream` | Reactive stream bundle wiring `std` and codec adaptors into the stream kernel. | `std` |
| `fraktor-remote-port` | Sans-IO port traits for the Artery remoting kernel. | `no_std` |
| `fraktor-remote-kernel-domain` | Pure domain models and decision logic extracted from the Artery remote kernel for Lean 4 / Aeneas verification. | `no_std` |
| `fraktor-remote-kernel` | Sans-IO Artery remoting kernel. | `no_std` (optional `std`) |
| `fraktor-remote-adaptor-std` | Standard library TCP, timer, clock, and flight recorder adaptors for remoting. | `std` |
| `fraktor-persistence-port` | Sans-IO plugin SPI traits and plugin registry contracts for persistence. | `no_std` |
| `fraktor-persistence-domain` | Pure value objects and decision logic for persistence, verified in Lean 4 / Aeneas. | `no_std` |
| `fraktor-testkit` | Test actors and probes for testing code built on the classic actor kernel. | `std` |
| `fraktor-testkit-typed` | `BehaviorTestKit`, `ActorTestKit`, `TestProbe`, and `LoggingTestKit` for testing typed actors. | `std` |
| `fraktor-stream-testkit` | Stream test probes (`TestSubscriber`, `TestPublisher`, `TestSink`). | `std` |
| `fraktor-remote-testkit` | Deterministic fake clock, timer, and transport ports for testing remoting. | `std` |

**Port and Adaptor.** The kernels never call the standard library or an async runtime directly. They reach the outside world only through `*-port` traits, and `*-adaptor-std` or `fraktor-actor-adaptor-tokio` supplies those traits for a concrete environment. The final binary links one execution host. Because the actor kernel depends on `fraktor-actor-port` alone, the same kernel code builds for a standard-library host and for an embedded target such as `thumbv7em-none-eabihf`. The execution host also supplies the randomness each actor system draws its uid from (`ExecutionHost::random_u64`), so an environment without `std` needs an adaptor that reads the platform's randomness. That adaptor is not built yet. Until it is, the bundle built without `std` links a stand-in host that panics when a system is created.

The bundle `fraktor-actor` enables the `std` feature by default and also offers `tokio` and `tracing`. Convenience re-exports for users will be settled before the first release, so import types from their defining crates as shown above.

### Migrating to the split actor kernel

- If you match type names in logs or `Message::payload_type_name()`, update the prefix for kernel and ask types to `fraktor_actor_kernel::kernel::`. Import kernel types from `fraktor_actor_kernel`, for example `use fraktor_actor_kernel::kernel::pattern::AskFuture;`.
- The `fraktor-actor` bundle registers the execution host for you. If you [provide your own host](website/docs/common/architecture.md) and enable `fraktor-actor-kernel/blocking-api`, implement `DeadlineTimer` and register the host once with `define_execution_host!(Host, deadlines)`. Without that feature, `define_execution_host!(Host)` still works.

## Verification and CI

- **Quint and 1:1 MBT.** Behavioral protocols are specified in Quint (`.qnt`) and verified against the real Rust execution paths through model-based replay tests with negative controls. See [Testing and Verification](docs/guides/testing-and-verification.md).
- **Lean 4 and Aeneas.** Pure decision logic across the five domain crates (`fraktor-actor-kernel-domain`, `fraktor-actor-typed-domain`, `fraktor-stream-kernel-domain`, `fraktor-remote-kernel-domain`, and `fraktor-persistence-domain`) is extracted to Lean 4 via Charon and Aeneas (`tools/lean/targets/`). See [Lean 4 and Aeneas](docs/guides/lean-aeneas.md).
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
- Subsystem design plans: [actor-typed](docs/design/actor-typed-plan.md), [stream](docs/design/stream-port-plan.md), [remote](docs/design/remote-port-plan.md)
- Progress ledger: [ledger/README.md](ledger/README.md)
- Build and check rules: [AGENTS.md](AGENTS.md)

## Getting help

- Issues: https://github.com/fraktor-io/fraktor-rs/issues
- Before reporting a difference from Pekko, check [docs/pekko-differences/](docs/pekko-differences/README.md). If it is already listed, the tracking issue is written there.

## Contributing

[AGENTS.md](AGENTS.md) carries the rules every change follows, and its table pairs each rule with the local command that checks it. Pekko v2.0.0 semantics come first, and a test comes before the implementation of each case.

## Acknowledgements

This project builds on the design and semantics of [Apache Pekko](https://pekko.apache.org/) and the Akka project from which Pekko derives. We are grateful to the Apache Pekko community and its contributors.

We use Pekko under the [Apache License, Version 2.0](https://www.apache.org/licenses/LICENSE-2.0) and reproduce the notices the license requires. The complete notices, including those of the projects Pekko itself builds on, are in [NOTICE](NOTICE).

fraktor-rs is an independent project. It is not an Apache Software Foundation project, it is not endorsed by the Apache Pekko community, and the name and logo of Apache Pekko belong to their owners and are not used as the name of this project.

## License

Apache-2.0. See [LICENSE-APACHE](LICENSE-APACHE). Each source file states its license in the `SPDX-License-Identifier` header at the top of the file, and the notices required for files derived from Apache Pekko (and Akka) are in [NOTICE](NOTICE).
