# Concepts

English | [日本語](concepts.ja.md)

This page explains the core architecture and runtime concepts of `fraktor-rs`.

## Typed-first actor model

`fraktor-actor-typed-kernel` is the primary API for application code. Every actor is defined by a `Behavior<T>` that accepts messages of a single type `T`, and callers communicate with it through a typed `ActorRef<T>`. Because the message type is checked at compile time, sending an unsupported message fails during compilation rather than at runtime.

Common `Behaviors` constructors cover state transitions and setup:

- `Behaviors::setup` runs initialization logic with an `ActorContext<T>`, such as spawning child actors or registering message adapters, and returns the initial behavior.
- `Behaviors::receive` and `Behaviors::receive_message` handle incoming messages and return the next `Behavior<T>` (`Behaviors::same()`, a new behavior holding updated state, `Behaviors::stopped()`, or `Behaviors::unhandled()`).
- `Behaviors::receive_signal` and `Behaviors::receive_with_signal` handle lifecycle signals such as `Signal::PreRestart`, `Signal::PostStop`, and `Signal::Terminated`.
- `Behaviors::try_receive_message` accepts fallible handlers that return `Result<Behavior<T>, ActorError>` so supervision strategies can react to typed errors.

Underneath `fraktor-actor-typed-kernel`, the classic actor kernel (`fraktor-actor-kernel`) manages actor cells, mailboxes, paths, dispatchers, and lifecycle transitions. You can interact with the classic layer directly when needed, or access it from a typed system via `ActorSystem::classic`.

## Actor hierarchy and supervision

Every `ActorSystem<T>` starts with a user guardian running the root `Behavior<T>`. Actors spawn child actors through `ActorContext::spawn` or `ActorContext::spawn_anonymous`, forming a supervision tree.

In `fraktor-actor-typed-kernel`, an uncaught failure stops the failing actor by default. To recover from expected errors, wrap the behavior in `Behaviors::supervise` and attach a `SupervisorStrategy`:

- `SupervisorStrategy::restart()` resets the actor to its initial behavior (optionally bounded by `with_limit` or delayed by `restart_with_backoff`).
- `SupervisorStrategy::resume()` keeps the current state and continues processing subsequent messages.
- `SupervisorStrategy::stop()` stops the actor cleanly.

By default, restarting a typed actor stops its children before recreating state. Use `with_stop_children(false)` on a restart strategy when child actors must survive a parent restart. Parents observe child termination through `ctx.watch(&child)` (producing `Signal::Terminated`) or `ctx.watch_with(&child, custom_message)`.

## Port & Adaptor and the `no_std` kernel

The actor and stream kernels (`fraktor-actor-kernel`, `fraktor-actor-typed-kernel`, `fraktor-stream-kernel`) are `#![no_std]` crates that use `alloc` and their corresponding port crates (`fraktor-actor-port`, `fraktor-stream-port`). They never import `std` or an async runtime directly.

This separation keeps the same kernel code portable across standard-library servers, Tokio applications, WebAssembly, and bare-metal embedded targets such as `thumbv7em-none-eabihf`. Every environment starts through the unified `ActorSystem::create` or `ActorSystem::create_with_setup` API, selecting its runtime through a `Setup`:

- `fraktor-actor-port` defines environment traits including `ExecutionHost`, `Clock`, `TaskSpawner`, `ThreadSpawner`, and `DispatcherExecutor`.
- `fraktor-actor-adaptor-std` implements those traits on the Rust standard library (`StdExecutionHost`, `SystemClock`, `ChannelBoundary`). Linking `fraktor-actor` (or `fraktor-actor-typed`) with its default `std` feature registers `StdRuntimeSetup` in `DEFAULT_RUNTIMES` so `ActorSystem::create` runs on a fork-join pool without manual driving; `ManualRuntimeSetup` opts into deterministic caller-driven execution.
- `fraktor-actor-adaptor-tokio` integrates with Tokio (`TokioClock`, `TokioSpawner`, `TokioChannel`) via `TokioRuntimeSetup`, running actors on Tokio workers (or entered dedicated threads on single-worker runtimes).
- `fraktor-actor-adaptor-wasm` runs actors on a single-threaded browser or Node event loop via `WasmRuntimeSetup` and a weak-reference `WasmPump` backed by `SystemDriver`.
- `fraktor-actor-adaptor-embassy` runs actors on an Embassy executor for Cortex-M microcontrollers via `EmbassyRuntimeSetup` and a weak-reference `EmbassyPump` backed by `SystemDriver`.
- `BoundaryRuntimeSetup` (`fraktor_actor_kernel::kernel::runtime_setup`) plugs any custom `ShardBoundary` into the same `ActorSystem::create_with_setup` startup path.
- `fraktor-actor` declares `links = "fraktor_actor_execution_host"`. Cargo rejects two packages with that same value in one dependency graph. It cannot detect a provider that omits the key. In this repository, `scripts/check_execution_host_definers.py` checks that packages defining host symbols outside tests declare the key.

## Reactive streams and backpressure

`fraktor-stream-kernel` provides a `no_std` reactive stream runtime modeled after Apache Pekko Streams. Pipelines are assembled from three composable building blocks:

- `Source` emits elements downstream.
- `Flow` transforms elements between an upstream input and a downstream output.
- `Sink` consumes elements and produces a materialized value.

Connecting a `Source` to a `Sink` (optionally through one or more `Flow` stages) produces a `RunnableGraph`. Calling `graph.run(&materializer)` or `source.run_with(&sink, &materializer)` starts an actor below the materializer's `StreamSupervisor` that runs the stages. Both calls return an error if the materializer has no supervisor. `async_boundary()` runs a part of the graph on an actor of its own.

A `Subscriber` receives a `Subscription` in `on_subscribe`. Calling `Subscription::request(n)` allows delivery of up to `n` more elements. This limits delivery but does not bound memory use: an asynchronous boundary requests up to its input buffer before the subscriber asks for elements.

`StreamMaterializer::shutdown` aborts active streams and rejects new materializations. An active subscriber can receive `AbruptTerminationError`. If you need all elements, wait for the stream to complete before shutting down the materializer.

For typed actors, `fraktor-stream-typed-kernel` connects messages to a stream through `ActorSource` and `ActorSink`. Use `ActorFlow::ask` when a stage needs a reply for each input.

## Pekko v2.0.0 compatibility and formal verification

`fraktor-rs` aligns its runtime semantics with Apache Pekko v2.0.0 under a clean-room Apache-2.0 implementation. Known behavioral differences are tracked in the repository under `docs/pekko-differences/`.

To keep concurrency and state-machine invariants sound across refactors, the project combines three verification layers:

- **Quint specifications** model actor lifecycle, supervision, timers, routing, and stream protocols as state machines.
- **Model-based testing (MBT)** replays Quint traces directly against the Rust runtime implementation.
- **Lean 4 proofs via Aeneas** verify pure decision logic extracted into zero-dependency domain crates (`fraktor-actor-domain`, `fraktor-actor-typed-domain`, `fraktor-stream-domain`, `fraktor-persistence-domain`, `fraktor-persistence-typed-domain`, `fraktor-remote-domain`, and `fraktor-edge-domain`).

## Related pages

- [Getting started](getting-started.md)
- [Guides](guides.md)
- [Examples](examples.md)
- [API reference](api-reference.md)
