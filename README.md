# fraktor-rs

A typed-first actor and stream runtime for Rust. It pairs a `no_std` kernel and a Port & Adaptor architecture with formal verification in Quint, model-based testing (MBT), and Lean 4.

English | [日本語](README.ja.md)

[![CI](https://github.com/fraktor-io/fraktor-rs/actions/workflows/main-pr-ci.yml/badge.svg?event=merge_group)](https://github.com/fraktor-io/fraktor-rs/actions/workflows/main-pr-ci.yml?query=event%3Amerge_group)
[![CodeQL](https://github.com/fraktor-io/fraktor-rs/actions/workflows/codeql.yml/badge.svg?branch=main&event=push)](https://github.com/fraktor-io/fraktor-rs/actions/workflows/codeql.yml?query=branch%3Amain+event%3Apush)
[![Trivy](https://img.shields.io/github/actions/workflow/status/fraktor-io/fraktor-rs/security.yml?branch=main&event=push&label=Trivy)](https://github.com/fraktor-io/fraktor-rs/actions/workflows/security.yml?query=branch%3Amain+event%3Apush)
[![License: Apache-2.0](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE-APACHE)
[![Rust: stable](https://img.shields.io/badge/rust-stable-orange.svg)](rust-toolchain.toml)
[![no_std](https://img.shields.io/badge/no__std-kernel-lightgrey.svg)](https://doc.rust-lang.org/reference/names/preludes.html#the-no_std-attribute)
[![Renovate](https://img.shields.io/badge/renovate-enabled-brightgreen.svg)](https://renovatebot.com)
[![Dependabot Alerts](https://img.shields.io/badge/dependabot-alerts-025e8c.svg)](https://github.com/fraktor-io/fraktor-rs/security/dependabot)
[![Lines of code](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/fraktor-io/fraktor-rs/badges/loc.json)](https://github.com/fraktor-io/fraktor-rs/actions/workflows/line-count.yml)
[![Rust lines of code](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/fraktor-io/fraktor-rs/badges/loc-rust.json)](https://github.com/fraktor-io/fraktor-rs/actions/workflows/line-count.yml)
[![CodSpeed](https://img.shields.io/endpoint?url=https://codspeed.io/badge.json)](https://app.codspeed.io/fraktor-io/fraktor-rs?utm_source=badge)

> **Development in progress.** The crates are not on crates.io yet (every crate has `publish = false`). The actor kernel and typed crates build without `std` (checked against `thumbv7em-none-eabihf` in CI), and the stream kernel crates are also `no_std`. Behavior aligns with [Apache Pekko](https://pekko.apache.org/) v2.0.0 with remaining differences tracked in [docs/pekko-differences/](docs/pekko-differences/README.md).

## Highlights

- **Typed-first actor model.** `fraktor-actor-typed` models actors with `Behavior<T>`, `Behaviors`, and `ActorRef<T>` so message protocols are checked at compile time. Supervision, timers, and stash live in the same `no_std` typed layer.
- **Stream runtime.** `fraktor-stream-kernel` provides a `no_std` reactive stream execution kernel with pure domain logic extracted into `fraktor-stream-kernel-domain` and test probes in `fraktor-stream-testkit`.
- **Port & Adaptor with a `no_std` kernel.** The actor and stream kernels never call the standard library or an async runtime directly. They talk to the outside world through traits in `fraktor-actor-port`, while `fraktor-actor-adaptor-std` and `fraktor-actor-adaptor-tokio` supply host implementations. The final binary links one execution host.
- **Formal verification.** State machines and concurrency protocols are specified in Quint (`.qnt`), replayed against the Rust implementation through 1:1 model-based tests (MBT), and pure domain rules in `fraktor-actor-kernel-domain`, `fraktor-actor-typed-domain` and `fraktor-stream-kernel-domain` are verified in Lean 4 via Aeneas.
- **Apache Pekko v2.0.0 compatibility.** Runtime semantics follow Apache Pekko v2.0.0 (derived from Akka). Known differences are tracked in [docs/pekko-differences/](docs/pekko-differences/README.md), and test-suite parity is recorded per test class in [ledger/nodes.yaml](ledger/nodes.yaml).

## Quickstart

### Requirements

- Rust with the stable toolchain ([rust-toolchain.toml](rust-toolchain.toml) names `stable`)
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

## Crate layout

| Crate | Role | `std` |
|:---|:---|:---|
| `fraktor-actor-port` | Traits through which the kernel reaches its environment (execution host, clock, spawner, and related ports). | `no_std` |
| `fraktor-actor-kernel-domain` | Pure domain models and decision logic extracted from the actor kernel for Lean 4 / Aeneas verification. | `no_std` |
| `fraktor-actor-kernel` | Actor kernel written against `fraktor-actor-port`. | `no_std` |
| `fraktor-actor-typed` | Typed actor layer (`Behavior`, `Behaviors`, `ActorContext`, `ActorSystem`, supervision, timers, stash) built on `fraktor-actor-kernel` and `fraktor-actor-port`. | `no_std` |
| `fraktor-actor-typed-domain` | Pure decision logic extracted from the typed actor layer for Lean 4 / Aeneas verification. | `no_std` |
| `fraktor-actor-adaptor-std` | Port implementations on the standard library. | `std` |
| `fraktor-actor-adaptor-tokio` | Port implementations on Tokio. | Tokio |
| `fraktor-actor` | Bundle that assembles a system on `std`. Holds the `adaptor` module and exposes the `std` and `tokio` features. | Optional |
| `fraktor-stream-kernel-domain` | Pure value objects and decision logic extracted from the stream kernel for Lean 4 / Aeneas verification. | `no_std` |
| `fraktor-stream-kernel` | Reactive stream execution kernel built on `no_std` + `alloc`. | `no_std` |
| `fraktor-stream-testkit` | Stream test probes (`TestSubscriber`, `TestPublisher`, `TestSink`). | `std` |
| `fraktor-testkit-typed` | `BehaviorTestKit`, `ActorTestKit`, `TestProbe`, and `LoggingTestKit` for testing typed actors. | `std` |
| `fraktor-testkit` | Test actors and probes for testing code built on the classic kernel. | `std` |

**Port & Adaptor.** The kernel never calls the standard library or an async runtime directly. It reaches the outside world only through the traits in `fraktor-actor-port`, and `fraktor-actor-adaptor-std` or `fraktor-actor-adaptor-tokio` supplies those traits for a concrete environment. The final binary links one execution host. Because the kernel depends on the port alone, the same kernel code builds for a standard-library host and for an embedded target such as `thumbv7em-none-eabihf`. The execution host also supplies the randomness each actor system draws its uid from (`ExecutionHost::random_u64`), so an environment without `std` needs an adaptor that reads the platform's randomness. That adaptor is not built yet. Until it is, the bundle built without `std` links a stand-in host that panics when a system is created.

The bundle `fraktor-actor` enables the `std` feature by default and also offers `tokio`. Convenience re-exports for users will be settled before the first release, so import types from their defining crates as shown above.

### Migrating to the split actor kernel

- If you match type names in logs or `Message::payload_type_name()`, update the prefix for kernel and ask types to `fraktor_actor_kernel::kernel::`. Import kernel types from `fraktor_actor_kernel`, for example `use fraktor_actor_kernel::kernel::pattern::AskFuture;`.
- The `fraktor-actor` bundle registers the execution host for you. If you [provide your own host](website/docs/common/architecture.md) and enable `fraktor-actor-kernel/blocking-api`, implement `DeadlineTimer` and register the host once with `define_execution_host!(Host, deadlines)`. Without that feature, `define_execution_host!(Host)` still works.

## Documentation

- See [GitHub Releases](https://github.com/fraktor-io/fraktor-rs/releases) for automatically generated notes on each version.
- Developer guides (porting, testing, Quint/MBT, Lean 4/Aeneas, GitHub workflow): [docs/guides/README.md](docs/guides/README.md)
- Runnable examples: [examples/README.md](examples/README.md)
- Design decisions: [docs/decisions/](docs/decisions/)
- Differences from Pekko v2.0.0: [docs/pekko-differences/](docs/pekko-differences/README.md)
- Actor-typed plan: [docs/design/actor-typed-plan.md](docs/design/actor-typed-plan.md)
- Stream plan: [docs/design/stream-port-plan.md](docs/design/stream-port-plan.md)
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
