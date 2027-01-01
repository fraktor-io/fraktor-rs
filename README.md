<p align="center">
  <img src="https://raw.githubusercontent.com/fraktor-io/fraktor-rs/main/docs/assets/logo.png" alt="fraktor-rs logo" width="180" />
</p>

# fraktor-rs

A typed-first actor, reactive stream, remoting, persistence, configuration, coordination, edge, and planned clustering runtime for Rust. It pairs `no_std` kernels and a Port and Adaptor architecture with formal verification in Quint, model-based testing (MBT), and Lean 4.

English | [日本語](https://github.com/fraktor-io/fraktor-rs/blob/main/README.ja.md) · [Documentation Site](https://docs.fraktor.io/)

**Project status** · Main Smoke runs on every push to `main`. See [Main PR CI](https://github.com/fraktor-io/fraktor-rs/actions/workflows/main-pr-ci.yml?query=event%3Apull_request) for pull request checks.

| Category | Badges |
| --- | --- |
| **Crates** | [![crates.io](https://img.shields.io/crates/v/fraktor-actor-typed.svg)](https://crates.io/crates/fraktor-actor-typed) [![docs.rs](https://docs.rs/fraktor-actor-typed/badge.svg)](https://docs.rs/fraktor-actor-typed) |
| **CI** | [![Main Smoke](https://github.com/fraktor-io/fraktor-rs/actions/workflows/main-smoke.yml/badge.svg?branch=main&event=push)](https://github.com/fraktor-io/fraktor-rs/actions/workflows/main-smoke.yml?query=branch%3Amain+event%3Apush) |
| **Rust / Toolchain** | [![MSRV: 1.95](https://img.shields.io/badge/MSRV-1.95-orange.svg)](https://github.com/fraktor-io/fraktor-rs/blob/main/Cargo.toml) [![no_std](https://img.shields.io/badge/no__std-kernel-lightgrey.svg)](https://doc.rust-lang.org/reference/names/preludes.html#the-no_std-attribute) |
| **Reviews** | [![CodeRabbit Pull Request Reviews](https://img.shields.io/coderabbit/prs/github/fraktor-io/fraktor-rs?utm_source=oss&utm_medium=github&utm_campaign=fraktor-io%2Ffraktor-rs&labelColor=171717&color=FF570A&link=https%3A%2F%2Fcoderabbit.ai&label=CodeRabbit+Reviews)](https://coderabbit.ai) [![Sourcery](https://img.shields.io/badge/Sourcery-enabled-brightgreen)](https://sourcery.ai) |
| **Quality & Metrics** | [![SonarQube Cloud Quality Gate](https://sonarcloud.io/api/project_badges/measure?project=fraktor-io_fraktor-rs&metric=alert_status)](https://sonarcloud.io/dashboard?id=fraktor-io_fraktor-rs) [![Coverage](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/fraktor-io/fraktor-rs/badges/coverage.json)](https://github.com/fraktor-io/fraktor-rs/actions/workflows/linux-coverage.yml) [![Lines of code](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/fraktor-io/fraktor-rs/badges/loc.json)](https://github.com/fraktor-io/fraktor-rs/actions/workflows/line-count.yml) [![Rust lines of code](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/fraktor-io/fraktor-rs/badges/loc-rust.json)](https://github.com/fraktor-io/fraktor-rs/actions/workflows/line-count.yml) |
| **Security & Dependencies** | [![Renovate](https://img.shields.io/badge/renovate-enabled-brightgreen.svg)](https://renovatebot.com) [![Dependabot Alerts](https://img.shields.io/badge/dependabot-alerts-025e8c.svg)](https://github.com/fraktor-io/fraktor-rs/security/dependabot) |
| **License** | [![License: Apache-2.0](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](https://github.com/fraktor-io/fraktor-rs/blob/main/LICENSE-APACHE) |

See [GitHub Actions](https://github.com/fraktor-io/fraktor-rs/actions) for all workflow runs. Failures of the core scheduled and verification workflows on `main` (CI, Main Smoke, Quint Verify, and Docs deploy) are tracked automatically as GitHub Issues.

> **Development in progress.** Pre-1.0 library crates have been published on [crates.io](https://crates.io/search?q=fraktor-) since `0.4.0` (cluster domain-only crates and internal testkits keep `publish = false` until their runtime crates are ready). The Crate groups table below links each published crate to crates.io and docs.rs. The `*-domain`, `*-port`, and `*-kernel` crates build without `std` (checked against `thumbv7em-none-eabihf` in CI for the actor stack). Cluster, Cluster Sharding, and Distributed Data currently provide their pure `no_std` domain models, with runtime crates planned. See the [Crate status matrix](https://docs.fraktor.io/common/crate-status-matrix/) for current crate-level status.

## Highlights

- **Typed-first and classic actors.** `crates/actor` and `crates/actor-typed` pair a `no_std` actor kernel with compile-time message protocols (`Behavior<T>`, `Behaviors`, `ActorRef<T>`), supervision, timers, stash, and host adaptors for `std`, Tokio, WebAssembly, and Embassy.
- **Reactive streams.** `crates/stream` and `crates/stream-typed` provide a `no_std` reactive stream execution kernel, typed materialization, `std`/Tokio I/O adaptors, deflate/gzip and zstd codecs, and deterministic stream test probes.
- **Sans-IO remoting and edge connectivity.** `crates/remote` implements sans-IO Artery remoting with `std`/Tokio adaptors and deterministic fakes in `crates/remote-testkit`. `crates/edge` adds a `no_std` edge client bridge and a Tokio TCP/TLS/WebSocket gateway proxy.
- **Persistence and event sourcing.** `crates/persistence`, `crates/persistence-typed`, `crates/persistence-query`, `crates/persistence-testkit`, and `crates/persistence-tck` define a `no_std` sans-IO plugin SPI, classic and typed event sourcing, demand-driven query sources, in-memory test plugins, and reusable plugin conformance suites (TCK).
- **Configuration and coordination.** HOCON and JSON settings are read with the `no_std` [`fraktor-config-*`](https://github.com/fraktor-io/config-rs) crates, which are developed in their own repository. `crates/coordination` provides lease-based coordination so at most one owner holds a named resource at a time.
- **Cluster roadmap (domain layer in progress).** `crates/cluster`, `crates/cluster-sharding`, and `crates/distributed-data` already host the pure `no_std` membership, sharding, and CRDT domain models; runtime and networking crates are planned next.
- **Formal verification and static architecture gates.** Protocols are specified in Quint (`.qnt`) and replayed against Rust through 1:1 model-based tests (MBT). Pure domain logic across all 12 `*-domain` crates is verified in Lean 4 via Aeneas. `tools/syn-check` enforces structural rules without suppressions, and daily `cargo-fuzz` targets in [fuzz/](https://github.com/fraktor-io/fraktor-rs/blob/main/fuzz/README.md) exercise untrusted-input parsers and codecs.

## Quickstart

### Requirements

- Rust toolchain `1.100.1` pinned in [rust-toolchain.toml](https://github.com/fraktor-io/fraktor-rs/blob/main/rust-toolchain.toml), with minimum supported Rust version `1.95` declared in [Cargo.toml](https://github.com/fraktor-io/fraktor-rs/blob/main/Cargo.toml)

### Install

Add [`fraktor-actor-typed`](https://crates.io/crates/fraktor-actor-typed) ([docs.rs](https://docs.rs/fraktor-actor-typed/latest/fraktor_actor_typed/)) and [`fraktor-actor-typed-kernel`](https://crates.io/crates/fraktor-actor-typed-kernel) ([docs.rs](https://docs.rs/fraktor-actor-typed-kernel/latest/fraktor_actor_typed_kernel/)) from crates.io to `Cargo.toml`:

```toml
[dependencies]
fraktor-actor-typed = "0.4"
fraktor-actor-typed-kernel = "0.4"
```

To track `main` directly, use Git dependencies:

```toml
[dependencies]
fraktor-actor-typed = { git = "https://github.com/fraktor-io/fraktor-rs", branch = "main" }
fraktor-actor-typed-kernel = { git = "https://github.com/fraktor-io/fraktor-rs", branch = "main" }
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

Add `fraktor-actor = { version = "0.4", features = ["tokio"] }` (or `{ git = "https://github.com/fraktor-io/fraktor-rs", branch = "main", features = ["tokio"] }` until `0.4.0` is published on crates.io) and `tokio = { version = "1", features = ["macros", "rt-multi-thread"] }` to `Cargo.toml`, then pass `TokioRuntimeSetup::try_current()?` to `ActorSystem::create_with_setup`:

```rust
use std::error::Error;

use fraktor_actor::adaptor::TokioRuntimeSetup;
use fraktor_actor_typed_kernel::actor_system::ActorSystem;

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
  let system = ActorSystem::create_with_setup(guardian(), "hello", TokioRuntimeSetup::try_current()?)?;
  system.tell(String::from("fraktor"));
  system.when_terminated().await?;
  Ok(())
}
```

To run the same guardian on other runtimes (`ManualRuntimeSetup`, `EmbassyRuntimeSetup`, `WasmRuntimeSetup`, or `BoundaryRuntimeSetup`), see the [Guides](https://github.com/fraktor-io/fraktor-rs/blob/main/website/docs/user/guides.md).

## Crate groups

Library crates live at `crates/<group>/<role>` (for example, `crates/actor-typed/kernel` holds `fraktor-actor-typed-kernel`), alongside the runnable `examples` member. In the `Crates` column, each crate name links to crates.io and `docs.rs` links to the API documentation of its latest release. Browse each group README below for its child crates, or read the [Overview](https://docs.fraktor.io/common/overview/), [Architecture](https://docs.fraktor.io/common/architecture/), and auto-generated [Crate status matrix](https://docs.fraktor.io/common/crate-status-matrix/) on `docs.fraktor.io`.

| Group | Focus | Roles present | Crates |
| :--- | :--- | :--- | :--- |
| [actor](https://github.com/fraktor-io/fraktor-rs/blob/main/crates/actor/README.md) | Classic `no_std` actor kernel, ports, domain, host adaptors (`std`, Tokio, Wasm, Embassy), and bundle | `domain`, `port`, `kernel`, `adaptor-*`, `bundle` | [`fraktor-actor-domain`](https://crates.io/crates/fraktor-actor-domain) ([docs.rs](https://docs.rs/fraktor-actor-domain/latest/fraktor_actor_domain/))<br>[`fraktor-actor-port`](https://crates.io/crates/fraktor-actor-port) ([docs.rs](https://docs.rs/fraktor-actor-port/latest/fraktor_actor_port/))<br>[`fraktor-actor-kernel`](https://crates.io/crates/fraktor-actor-kernel) ([docs.rs](https://docs.rs/fraktor-actor-kernel/latest/fraktor_actor_kernel/))<br>[`fraktor-actor-adaptor-embassy`](https://crates.io/crates/fraktor-actor-adaptor-embassy) ([docs.rs](https://docs.rs/fraktor-actor-adaptor-embassy/latest/fraktor_actor_adaptor_embassy/))<br>[`fraktor-actor-adaptor-std`](https://crates.io/crates/fraktor-actor-adaptor-std) ([docs.rs](https://docs.rs/fraktor-actor-adaptor-std/latest/fraktor_actor_adaptor_std/))<br>[`fraktor-actor-adaptor-tokio`](https://crates.io/crates/fraktor-actor-adaptor-tokio) ([docs.rs](https://docs.rs/fraktor-actor-adaptor-tokio/latest/fraktor_actor_adaptor_tokio/))<br>[`fraktor-actor-adaptor-wasm`](https://crates.io/crates/fraktor-actor-adaptor-wasm) ([docs.rs](https://docs.rs/fraktor-actor-adaptor-wasm/latest/fraktor_actor_adaptor_wasm/))<br>[`fraktor-actor`](https://crates.io/crates/fraktor-actor) ([docs.rs](https://docs.rs/fraktor-actor/latest/fraktor_actor/)) |
| [actor-typed](https://github.com/fraktor-io/fraktor-rs/blob/main/crates/actor-typed/README.md) | Typed actors (`Behavior<T>`, `ActorRef<T>`) on the actor kernel | `domain`, `kernel`, `bundle` | [`fraktor-actor-typed-domain`](https://crates.io/crates/fraktor-actor-typed-domain) ([docs.rs](https://docs.rs/fraktor-actor-typed-domain/latest/fraktor_actor_typed_domain/))<br>[`fraktor-actor-typed-kernel`](https://crates.io/crates/fraktor-actor-typed-kernel) ([docs.rs](https://docs.rs/fraktor-actor-typed-kernel/latest/fraktor_actor_typed_kernel/))<br>[`fraktor-actor-typed`](https://crates.io/crates/fraktor-actor-typed) ([docs.rs](https://docs.rs/fraktor-actor-typed/latest/fraktor_actor_typed/)) |
| [actor-testkit](https://github.com/fraktor-io/fraktor-rs/blob/main/crates/actor-testkit/README.md) | Test probes and actors for classic actors | `bundle` | [`fraktor-testkit`](https://crates.io/crates/fraktor-testkit) ([docs.rs](https://docs.rs/fraktor-testkit/latest/fraktor_testkit/)) |
| [actor-testkit-typed](https://github.com/fraktor-io/fraktor-rs/blob/main/crates/actor-testkit-typed/README.md) | `BehaviorTestKit`, `ActorTestKit`, and typed test probes | `bundle` | [`fraktor-testkit-typed`](https://crates.io/crates/fraktor-testkit-typed) ([docs.rs](https://docs.rs/fraktor-testkit-typed/latest/fraktor_testkit_typed/)) |
| [stream](https://github.com/fraktor-io/fraktor-rs/blob/main/crates/stream/README.md) | Reactive stream kernel, ports, domain, I/O and codec adaptors (`std`, Tokio, deflate, zstd), and bundle | `domain`, `port`, `kernel`, `adaptor-*`, `bundle` | [`fraktor-stream-domain`](https://crates.io/crates/fraktor-stream-domain) ([docs.rs](https://docs.rs/fraktor-stream-domain/latest/fraktor_stream_domain/))<br>[`fraktor-stream-port`](https://crates.io/crates/fraktor-stream-port) ([docs.rs](https://docs.rs/fraktor-stream-port/latest/fraktor_stream_port/))<br>[`fraktor-stream-kernel`](https://crates.io/crates/fraktor-stream-kernel) ([docs.rs](https://docs.rs/fraktor-stream-kernel/latest/fraktor_stream_kernel/))<br>[`fraktor-stream-adaptor-deflate`](https://crates.io/crates/fraktor-stream-adaptor-deflate) ([docs.rs](https://docs.rs/fraktor-stream-adaptor-deflate/latest/fraktor_stream_adaptor_deflate/))<br>[`fraktor-stream-adaptor-std`](https://crates.io/crates/fraktor-stream-adaptor-std) ([docs.rs](https://docs.rs/fraktor-stream-adaptor-std/latest/fraktor_stream_adaptor_std/))<br>[`fraktor-stream-adaptor-tokio`](https://crates.io/crates/fraktor-stream-adaptor-tokio) ([docs.rs](https://docs.rs/fraktor-stream-adaptor-tokio/latest/fraktor_stream_adaptor_tokio/))<br>[`fraktor-stream-adaptor-zstd`](https://crates.io/crates/fraktor-stream-adaptor-zstd) ([docs.rs](https://docs.rs/fraktor-stream-adaptor-zstd/latest/fraktor_stream_adaptor_zstd/))<br>[`fraktor-stream`](https://crates.io/crates/fraktor-stream) ([docs.rs](https://docs.rs/fraktor-stream/latest/fraktor_stream/)) |
| [stream-typed](https://github.com/fraktor-io/fraktor-rs/blob/main/crates/stream-typed/README.md) | Typed stream materialization and actor interop | `kernel`, `bundle` | [`fraktor-stream-typed-kernel`](https://crates.io/crates/fraktor-stream-typed-kernel) ([docs.rs](https://docs.rs/fraktor-stream-typed-kernel/latest/fraktor_stream_typed_kernel/))<br>[`fraktor-stream-typed`](https://crates.io/crates/fraktor-stream-typed) ([docs.rs](https://docs.rs/fraktor-stream-typed/latest/fraktor_stream_typed/)) |
| [stream-testkit](https://github.com/fraktor-io/fraktor-rs/blob/main/crates/stream-testkit/README.md) | Stream test probes (`TestSubscriber`, `TestPublisher`, `TestSink`) | `bundle` | [`fraktor-stream-testkit`](https://crates.io/crates/fraktor-stream-testkit) ([docs.rs](https://docs.rs/fraktor-stream-testkit/latest/fraktor_stream_testkit/)) |
| [remote](https://github.com/fraktor-io/fraktor-rs/blob/main/crates/remote/README.md) | Sans-IO Artery remoting kernel, ports, domain, `std`/Tokio adaptors, and bundle | `domain`, `port`, `kernel`, `adaptor-*`, `bundle` | [`fraktor-remote-domain`](https://crates.io/crates/fraktor-remote-domain) ([docs.rs](https://docs.rs/fraktor-remote-domain/latest/fraktor_remote_domain/))<br>[`fraktor-remote-port`](https://crates.io/crates/fraktor-remote-port) ([docs.rs](https://docs.rs/fraktor-remote-port/latest/fraktor_remote_port/))<br>[`fraktor-remote-kernel`](https://crates.io/crates/fraktor-remote-kernel) ([docs.rs](https://docs.rs/fraktor-remote-kernel/latest/fraktor_remote_kernel/))<br>[`fraktor-remote-adaptor-std`](https://crates.io/crates/fraktor-remote-adaptor-std) ([docs.rs](https://docs.rs/fraktor-remote-adaptor-std/latest/fraktor_remote_adaptor_std/))<br>[`fraktor-remote-adaptor-tokio`](https://crates.io/crates/fraktor-remote-adaptor-tokio) ([docs.rs](https://docs.rs/fraktor-remote-adaptor-tokio/latest/fraktor_remote_adaptor_tokio/))<br>[`fraktor-remote`](https://crates.io/crates/fraktor-remote) ([docs.rs](https://docs.rs/fraktor-remote/latest/fraktor_remote/)) |
| [remote-testkit](https://github.com/fraktor-io/fraktor-rs/blob/main/crates/remote-testkit/README.md) | Deterministic fake clock, timer, and transport ports for remoting tests | `bundle` | [`fraktor-remote-testkit`](https://crates.io/crates/fraktor-remote-testkit) ([docs.rs](https://docs.rs/fraktor-remote-testkit/latest/fraktor_remote_testkit/)) |
| [persistence](https://github.com/fraktor-io/fraktor-rs/blob/main/crates/persistence/README.md) | Sans-IO plugin SPI, classic event sourcing kernel, domain, `std`/Tokio adaptors, and bundle | `domain`, `port`, `kernel`, `adaptor-*`, `bundle` | [`fraktor-persistence-domain`](https://crates.io/crates/fraktor-persistence-domain) ([docs.rs](https://docs.rs/fraktor-persistence-domain/latest/fraktor_persistence_domain/))<br>[`fraktor-persistence-port`](https://crates.io/crates/fraktor-persistence-port) ([docs.rs](https://docs.rs/fraktor-persistence-port/latest/fraktor_persistence_port/))<br>[`fraktor-persistence-kernel`](https://crates.io/crates/fraktor-persistence-kernel) ([docs.rs](https://docs.rs/fraktor-persistence-kernel/latest/fraktor_persistence_kernel/))<br>[`fraktor-persistence-adaptor-std`](https://crates.io/crates/fraktor-persistence-adaptor-std) ([docs.rs](https://docs.rs/fraktor-persistence-adaptor-std/latest/fraktor_persistence_adaptor_std/))<br>[`fraktor-persistence-adaptor-tokio`](https://crates.io/crates/fraktor-persistence-adaptor-tokio) ([docs.rs](https://docs.rs/fraktor-persistence-adaptor-tokio/latest/fraktor_persistence_adaptor_tokio/))<br>[`fraktor-persistence`](https://crates.io/crates/fraktor-persistence) ([docs.rs](https://docs.rs/fraktor-persistence/latest/fraktor_persistence/)) |
| [persistence-typed](https://github.com/fraktor-io/fraktor-rs/blob/main/crates/persistence-typed/README.md) | Typed event sourcing with move-only state and events | `domain`, `kernel`, `bundle` | [`fraktor-persistence-typed-domain`](https://crates.io/crates/fraktor-persistence-typed-domain) ([docs.rs](https://docs.rs/fraktor-persistence-typed-domain/latest/fraktor_persistence_typed_domain/))<br>[`fraktor-persistence-typed-kernel`](https://crates.io/crates/fraktor-persistence-typed-kernel) ([docs.rs](https://docs.rs/fraktor-persistence-typed-kernel/latest/fraktor_persistence_typed_kernel/))<br>[`fraktor-persistence-typed`](https://crates.io/crates/fraktor-persistence-typed) ([docs.rs](https://docs.rs/fraktor-persistence-typed/latest/fraktor_persistence_typed/)) |
| [persistence-query](https://github.com/fraktor-io/fraktor-rs/blob/main/crates/persistence-query/README.md) | Demand-driven persistence query sources | `bundle` | [`fraktor-persistence-query`](https://crates.io/crates/fraktor-persistence-query) ([docs.rs](https://docs.rs/fraktor-persistence-query/latest/fraktor_persistence_query/)) |
| [persistence-testkit](https://github.com/fraktor-io/fraktor-rs/blob/main/crates/persistence-testkit/README.md) | In-memory persistence plugins and fault-injection hooks | `bundle` | [`fraktor-persistence-testkit`](https://crates.io/crates/fraktor-persistence-testkit) ([docs.rs](https://docs.rs/fraktor-persistence-testkit/latest/fraktor_persistence_testkit/)) |
| [persistence-tck](https://github.com/fraktor-io/fraktor-rs/blob/main/crates/persistence-tck/README.md) | Reusable conformance suites (TCK) for third-party persistence plugins | `bundle` | [`fraktor-persistence-tck`](https://crates.io/crates/fraktor-persistence-tck) ([docs.rs](https://docs.rs/fraktor-persistence-tck/latest/fraktor_persistence_tck/)) |
| [coordination](https://github.com/fraktor-io/fraktor-rs/blob/main/crates/coordination/README.md) | Leases ensuring at most one owner per named resource | `domain`, `bundle` | [`fraktor-coordination-domain`](https://crates.io/crates/fraktor-coordination-domain) ([docs.rs](https://docs.rs/fraktor-coordination-domain/latest/fraktor_coordination_domain/))<br>[`fraktor-coordination`](https://crates.io/crates/fraktor-coordination) ([docs.rs](https://docs.rs/fraktor-coordination/latest/fraktor_coordination/)) |
| [edge](https://github.com/fraktor-io/fraktor-rs/blob/main/crates/edge/README.md) | `no_std` edge client bridge and Tokio TCP/TLS/WebSocket gateway proxy | `domain`, `port`, `kernel`, `adaptor-tokio`, `bundle` | [`fraktor-edge-domain`](https://crates.io/crates/fraktor-edge-domain) ([docs.rs](https://docs.rs/fraktor-edge-domain/latest/fraktor_edge_domain/))<br>[`fraktor-edge-port`](https://crates.io/crates/fraktor-edge-port) ([docs.rs](https://docs.rs/fraktor-edge-port/latest/fraktor_edge_port/))<br>[`fraktor-edge-kernel`](https://crates.io/crates/fraktor-edge-kernel) ([docs.rs](https://docs.rs/fraktor-edge-kernel/latest/fraktor_edge_kernel/))<br>[`fraktor-edge-adaptor-tokio`](https://crates.io/crates/fraktor-edge-adaptor-tokio) ([docs.rs](https://docs.rs/fraktor-edge-adaptor-tokio/latest/fraktor_edge_adaptor_tokio/))<br>[`fraktor-edge`](https://crates.io/crates/fraktor-edge) ([docs.rs](https://docs.rs/fraktor-edge/latest/fraktor_edge/)) |
| [cluster](https://github.com/fraktor-io/fraktor-rs/blob/main/crates/cluster/README.md) | Cluster membership value objects and decision logic (runtime crates planned) | `domain` | `fraktor-cluster-domain` (not published) |
| [cluster-sharding](https://github.com/fraktor-io/fraktor-rs/blob/main/crates/cluster-sharding/README.md) | Cluster sharding allocation and entity state logic (runtime crates planned) | `domain` | `fraktor-cluster-sharding-domain` (not published) |
| [distributed-data](https://github.com/fraktor-io/fraktor-rs/blob/main/crates/distributed-data/README.md) | Replicated data types (CRDTs) and merge logic (replicator planned) | `domain` | `fraktor-distributed-data-domain` (not published) |

**Port and Adaptor.** Kernels never call `std` or an async runtime directly; they talk to their environment through `*-port` traits while `*-adaptor-*` crates supply concrete hosts (`std`, Tokio, Wasm, Embassy). The final binary links one execution host. See [Architecture](https://docs.fraktor.io/common/architecture/) for dependency rules and custom-host registration (`define_execution_host!(Host)`).

## Verification and CI

- **Quint and 1:1 MBT.** Behavioral protocols are specified in Quint (`.qnt`) and verified against real Rust execution paths through model-based replay tests with negative controls. See [Testing and Verification](https://github.com/fraktor-io/fraktor-rs/blob/main/docs/guides/testing-and-verification.md).
- **Lean 4 and Aeneas.** Pure decision logic across the 12 `*-domain` crates is extracted to Lean 4 via Charon and Aeneas (`tools/lean/targets/`). See [Lean 4 and Aeneas](https://github.com/fraktor-io/fraktor-rs/blob/main/docs/guides/lean-aeneas.md).
- **Static structural checks.** [tools/syn-check](https://github.com/fraktor-io/fraktor-rs/blob/main/tools/syn-check/README.md) runs on the stable toolchain to enforce `type-per-file`, `module-wiring`, `port-adaptor-boundary`, `cfg-std-forbid`, `lock-callback`, `tell-self-sender`, `inline-qualified-path`, and `package-cohesion` (`tools/syn-check/cohesion.lock`) with zero suppression comments.
- **Nightly fuzzing.** A separate `cargo-fuzz` workspace in [fuzz/](https://github.com/fraktor-io/fraktor-rs/blob/main/fuzz/README.md) runs daily against untrusted-input parsers, framing, and codecs.

## Documentation

- Documentation site: https://docs.fraktor.io/ (source in [website/docs/index.md](https://github.com/fraktor-io/fraktor-rs/blob/main/website/docs/index.md))
- Crate status matrix: https://docs.fraktor.io/common/crate-status-matrix/
- [Repository rules and verification records](https://github.com/fraktor-io/fraktor-rs/blob/main/docs/README.md)
- Release notes: see the [release policy](https://github.com/fraktor-io/fraktor-rs/blob/main/docs/guides/releasing.md)
- Developer guides (porting, coding rules, testing, Quint/MBT, Lean 4/Aeneas, GitHub workflow): [docs/guides/README.md](https://github.com/fraktor-io/fraktor-rs/blob/main/docs/guides/README.md)
- Security guidance: [website/docs/user/security.md](https://github.com/fraktor-io/fraktor-rs/blob/main/website/docs/user/security.md)
- Runnable examples: [examples/README.md](https://github.com/fraktor-io/fraktor-rs/blob/main/examples/README.md)
- Semantic differences log: [docs/pekko-differences/](https://github.com/fraktor-io/fraktor-rs/blob/main/docs/pekko-differences/README.md)
- Structural checker (`syn-check`): [tools/syn-check/README.md](https://github.com/fraktor-io/fraktor-rs/blob/main/tools/syn-check/README.md)
- Fuzz targets: [fuzz/README.md](https://github.com/fraktor-io/fraktor-rs/blob/main/fuzz/README.md)
- Subsystem design plans: [actor-typed](https://github.com/fraktor-io/fraktor-rs/blob/main/docs/design/actor-typed-plan.md), [stream](https://github.com/fraktor-io/fraktor-rs/blob/main/docs/design/stream-port-plan.md), [remote](https://github.com/fraktor-io/fraktor-rs/blob/main/docs/design/remote-port-plan.md), [config](https://github.com/fraktor-io/fraktor-rs/blob/main/docs/design/config-hocon-architecture.md), [cluster](https://github.com/fraktor-io/fraktor-rs/blob/main/docs/design/cluster-port-plan.md)
- Progress ledger: [ledger/README.md](https://github.com/fraktor-io/fraktor-rs/blob/main/ledger/README.md)
- Build and check rules: [AGENTS.md](https://github.com/fraktor-io/fraktor-rs/blob/main/AGENTS.md)

## Getting help

- Issues: https://github.com/fraktor-io/fraktor-rs/issues
- Before reporting a behavioral difference, check [docs/pekko-differences/](https://github.com/fraktor-io/fraktor-rs/blob/main/docs/pekko-differences/README.md). If it is already listed, the tracking issue is written there.

## Contributing

[CONTRIBUTING.md](https://github.com/fraktor-io/fraktor-rs/blob/main/CONTRIBUTING.md) explains how to set up the repository, check a change, and open a pull request. Everyone who takes part follows the [Code of Conduct](https://github.com/fraktor-io/fraktor-rs/blob/main/CODE_OF_CONDUCT.md). Report vulnerabilities privately as [SECURITY.md](https://github.com/fraktor-io/fraktor-rs/blob/main/SECURITY.md) describes. [ACCESSIBILITY.md](https://github.com/fraktor-io/fraktor-rs/blob/main/ACCESSIBILITY.md) covers accessibility support, known limitations, and how to report a barrier.

[AGENTS.md](https://github.com/fraktor-io/fraktor-rs/blob/main/AGENTS.md) carries the rules every change follows, and its table pairs each rule with the local command that checks it.

## Acknowledgements

This project builds on the design and semantics of [Apache Pekko](https://pekko.apache.org/) and the Akka project from which Pekko derives. We are grateful to the Apache Pekko community and its contributors.

We use Pekko under the [Apache License, Version 2.0](https://www.apache.org/licenses/LICENSE-2.0) and reproduce the notices the license requires. The complete notices, including those of the projects Pekko itself builds on, are in [NOTICE](https://github.com/fraktor-io/fraktor-rs/blob/main/NOTICE).

fraktor-rs is an independent project. It is not an Apache Software Foundation project, it is not endorsed by the Apache Pekko community, and the name and logo of Apache Pekko belong to their owners and are not used as the name of this project.

## License

Apache-2.0. See [LICENSE-APACHE](https://github.com/fraktor-io/fraktor-rs/blob/main/LICENSE-APACHE). Each source file states its license in the `SPDX-License-Identifier` header at the top of the file, and the notices required for files derived from Apache Pekko (and Akka) are in [NOTICE](https://github.com/fraktor-io/fraktor-rs/blob/main/NOTICE).
