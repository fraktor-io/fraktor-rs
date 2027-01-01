# Guides

English | [日本語](guides.ja.md)

These how-to guides show how to accomplish common application tasks in `fraktor-rs`. Every snippet matches the current workspace APIs and runnable examples under `examples/`.

## Choose an execution runtime

Every execution adaptor starts an actor system through the same entry points: `ActorSystem::create` or `ActorSystem::create_with_setup`. This holds for both typed (`fraktor_actor_typed_kernel::actor_system::ActorSystem<T>`) and classic (`fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem`) systems.

An `ActorSystemSetup` holds at most one runtime setup. Adding a second runtime setup with `.and(...)` or `.with_setup(...)` replaces the earlier one, so a test can start from an application setup and append `ManualRuntimeSetup::new()`.

### Share one typed guardian across `std` and Tokio

A typed guardian behavior does not depend on any runtime adaptor:

```rust
use fraktor_actor_typed_kernel::behavior::{Behavior, Behaviors};

fn hello_world() -> Behavior<String> {
  Behaviors::receive_message(|whom: String| {
    println!("Hello, {whom}!");
    Behaviors::stopped()
  })
}
```

#### Run on `std` (default runtime and `StdRuntimeSetup`)

`ActorSystem::create` starts a system on the default `std` runtime, whose default dispatcher runs on a fork-join thread pool. Nobody drives the system, so `run_until_idle` and `run_one` panic on it and point to `ManualRuntimeSetup`.

```rust
use std::{error::Error, time::Duration};

use fraktor_actor_typed as _;
use fraktor_actor_typed_kernel::actor_system::ActorSystem;

fn main() -> Result<(), Box<dyn Error>> {
  let system = ActorSystem::create(hello_world(), "hello")?;
  system.tell(String::from("fraktor"));
  system.when_terminated().try_await_result(Duration::from_secs(10))?;
  Ok(())
}
```

The `std` feature of `fraktor-actor` (enabled by default) registers `StdRuntimeSetup` in `DEFAULT_RUNTIMES` at link time. When a binary imports only kernel types, add one bundle link line so the linker includes the execution host and default runtime:

| API | Import | Bundle link |
| :--- | :--- | :--- |
| Classic | `use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;` | `use fraktor_actor as _;` |
| Typed | `use fraktor_actor_typed_kernel::actor_system::ActorSystem;` | `use fraktor_actor_typed as _;` |

To select the `std` runtime explicitly, or to override another runtime in an `ActorSystemSetup`, pass `StdRuntimeSetup` to `ActorSystem::create_with_setup`:

```rust
use std::{error::Error, time::Duration};

use fraktor_actor::adaptor::StdRuntimeSetup;
use fraktor_actor_typed_kernel::actor_system::ActorSystem;

fn main() -> Result<(), Box<dyn Error>> {
  let system = ActorSystem::create_with_setup(hello_world(), "hello", StdRuntimeSetup)?;
  system.tell(String::from("fraktor"));
  system.when_terminated().try_await_result(Duration::from_secs(10))?;
  Ok(())
}
```

Enabling the `tokio` feature does not change the default runtime. Run the repository examples with `cargo run -p fraktor-examples --example typed_adaptor_std_hello` (typed) or `cargo run -p fraktor-examples --example adaptor_std_hello` (classic).

#### Run the same guardian on Tokio (`TokioRuntimeSetup`)

Enable the `tokio` feature on `fraktor-actor` (or `fraktor-actor-typed`) and pass `TokioRuntimeSetup` to `ActorSystem::create_with_setup`. Use `TokioRuntimeSetup::try_current()`, `TokioRuntimeSetup::current()`, or `TokioRuntimeSetup::new(handle)`:

```rust
use std::error::Error;

use fraktor_actor::adaptor::TokioRuntimeSetup;
use fraktor_actor_typed_kernel::actor_system::ActorSystem;

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
  let system = ActorSystem::create_with_setup(hello_world(), "hello", TokioRuntimeSetup::try_current()?)?;
  system.tell(String::from("fraktor"));
  system.when_terminated().await?;
  Ok(())
}
```

Nobody drives a Tokio actor system:

- On a `current_thread` runtime or a multi-thread runtime with one worker, the default dispatcher runs actors on dedicated threads that have entered the Tokio runtime. A blocking actor does not stall the Tokio worker, and multiple actors run concurrently.
- On a multi-thread runtime with two or more workers, the default dispatcher runs actors directly on those Tokio workers.
- Actors can call Tokio APIs such as `tokio::spawn` in both configurations.
- If the Tokio runtime shuts down before the actor system finishes, a rescue thread finishes queued work instead of discarding it.

Run the repository examples with `cargo run -p fraktor-examples --example typed_adaptor_tokio_hello --features tokio` (typed) or `cargo run -p fraktor-examples --example adaptor_tokio_hello --features tokio` (classic).

### Run cooperatively on Embassy (`EmbassyRuntimeSetup` and `EmbassyPump`)

On single-executor Cortex-M targets, pass `EmbassyRuntimeSetup::new(host)` to `ActorSystem::create_with_setup` and attach an `EmbassyPump`. `EmbassyPump` wraps a weak-reference `SystemDriver`, so the application keeps ownership of `ActorSystem` without a reference cycle:

```rust
use core::task::Poll;

use fraktor_actor_adaptor_embassy::{EmbassyPump, EmbassyRuntimeSetup};
use fraktor_actor_kernel::kernel::actor::system_driver::DriveEnd;
use fraktor_actor_typed_kernel::actor_system::ActorSystem;

let system = ActorSystem::create_with_setup(hello_world(), "embassy", EmbassyRuntimeSetup::new(host))?;
let mut pump = EmbassyPump::attach(&system)?;

// In the host task loop:
loop {
  match pump.pump() {
    Poll::Pending => pump_signal.wait().await,
    Poll::Ready(DriveEnd::Terminated(_)) | Poll::Ready(DriveEnd::Released) => break,
    Poll::Ready(DriveEnd::Failed(failure)) => return Err(failure.into()),
  }
}
```

Use `EmbassyRuntimeSetup::with_profile` or `with_boundary_capacity` to apply bounded queue and scheduler defaults, and forward fired host timer tokens with `pump.on_timer(token)`. Each system accepts at most one attached driver; a second `attach` returns `DriverAttachError::AlreadyAttached`. Embassy registers no default runtime and disallows blocking waits.

### Run cooperatively on WebAssembly (`WasmRuntimeSetup` and `WasmPump`)

On a single-threaded browser or Node event loop, start the system with `WasmRuntimeSetup::new(host)` and drive it with `WasmPump`:

```rust
use core::task::Poll;

use fraktor_actor_adaptor_wasm::{WasmPump, WasmRuntimeSetup};
use fraktor_actor_kernel::kernel::actor::system_driver::DriveEnd;
use fraktor_actor_typed_kernel::actor_system::ActorSystem;

let system = ActorSystem::create_with_setup(hello_world(), "wasm", WasmRuntimeSetup::new(host))?;
let mut pump = WasmPump::attach(&system)?;

// Call from the exported host pump callback:
match pump.pump() {
  Poll::Pending => {}
  Poll::Ready(DriveEnd::Terminated(_)) | Poll::Ready(DriveEnd::Released) => {}
  Poll::Ready(DriveEnd::Failed(failure)) => report(&failure),
}
```

Forward host timer callbacks with `pump.on_timer(token)`. Never call blocking waits such as `await_result` on the thread that pumps `WasmPump`, because the reply and deadline require later event-loop turns. No default runtime is registered on `wasm32-unknown-unknown`.

### Run deterministically in manual mode (`ManualRuntimeSetup`)

Use `ManualRuntimeSetup` when tests or simulations drive actor execution explicitly on the calling thread:

```rust
use fraktor_actor::adaptor::ManualRuntimeSetup;
use fraktor_actor_typed_kernel::actor_system::ActorSystem;

let mut system = ActorSystem::create_with_setup(hello_world(), "manual", ManualRuntimeSetup::new())?;
system.tell(String::from("fraktor"));
system.run_until_idle();
```

- `ManualRuntimeSetup::new()` uses the system clock and runs the scheduler on its own thread while the caller drives messages with `run_until_idle()` or `run_one()`.
- `ManualRuntimeSetup::with_clock(clock)` starts no scheduler thread, so due timers advance only during `run_until_idle()` or `run_one()`. Supplying a manual clock makes both delivery and time deterministic.

Calling `run_until_idle()` or `run_one()` on a background-driven system (`StdRuntimeSetup` or `TokioRuntimeSetup`) or on a system with an attached `SystemDriver` panics with guidance to use `ManualRuntimeSetup`.

### Supply a custom boundary (`BoundaryRuntimeSetup`)

When your application brings its own `Arc<dyn ShardBoundary>` (for example on a custom `no_std` platform), pass `BoundaryRuntimeSetup::new(boundary)` from `fraktor_actor_kernel::kernel::runtime_setup` to `ActorSystem::create_with_setup`:

```rust
use fraktor_actor_kernel::kernel::runtime_setup::BoundaryRuntimeSetup;
use fraktor_actor_typed_kernel::actor_system::ActorSystem;

let system = ActorSystem::create_with_setup(hello_world(), "custom", BoundaryRuntimeSetup::new(boundary))?;
```

One `BoundaryRuntimeSetup` starts one system. Reusing the same value for a second system returns a `ConfigurationError`.

The lower-level boundary constructors (`ActorSystem::new`, `ActorSystem::with_setup`) remain available for direct `ChannelBoundary::new()` wiring in tests. Passing a setup that also selects a runtime to those constructors fails with a `ConfigurationError`.

## Termination and `Drop` behavior

A Rust process exits when `main` returns, even if an actor system is still running on background threads. Control shutdown explicitly in `main`.

### `terminate()`, `when_terminated()`, and `close()`

- `system.terminate()` starts coordinated shutdown and returns a `TerminationFuture`. Subsequent calls return the same future. Calling `terminate()` right after `tell()` may stop the system before the user message is processed, because termination uses system messages that overtake user messages, matching Pekko.
- `system.when_terminated()` returns a `TerminationFuture` that completes after the root guardian stops and termination callbacks finish. Wait synchronously on `std` with `await_result(timeout)` or `try_await_result(timeout)`, or await it asynchronously on Tokio with `system.when_terminated().await`. It completes with `Ok(Terminated)`. When a log handler (the `EventSink` of the system) panics while it takes the report of a failed termination callback, or of a scheduler that failed to stop, the remaining callbacks still run and the future fails with a `TerminationFailure` that holds that panic, matching Pekko.
- `system.close()` calls `terminate()` and waits up to `close-actor-system-timeout` (60 seconds by default). It returns `TerminationWaitError::WaitTimedOut` after the limit and `TerminationWaitError::Failed` when `when_terminated()` fails.
- A failure of the root guardian `/` itself, such as sending `Kill` to `/`, stops every actor, while `when_terminated()` never completes, matching Pekko. Failures of your user guardian or child actors terminate the system normally.

### How `Drop` ends a system

Dropping the `ActorSystem` triggers termination. Whether `Drop` waits or returns immediately depends on who drives the system and whether the dropping thread is allowed to block:

- **Auto-wait (`WaitForPool` / `DriveHere`)**: On a thread where the execution host confirms the caller may block, where the boundary permits blocking (`ShardBoundary::may_block_caller`), and outside the system's own actor work, dropping a pooled system waits up to `close-actor-system-timeout` (`WaitForPool`). Dropping a caller-driven system drives shutdown up to the limit (`DriveHere`).
- **Hand-off (`HandOver`)**: Inside an async runtime (such as a Tokio task or `block_on`), inside an actor dropping its own system, on a thread whose host cannot confirm blocking is safe, or when a `SystemDriver` (`EmbassyPump` or `WasmPump`) is attached, `Drop` starts termination, retains the executor internally until shutdown finishes, and returns immediately without blocking a runtime worker.

Because `HandOver` returns before `PostStop` handlers finish, a process can exit before cleanup runs if `main` returns right after dropping `system`. Always wait on `system.when_terminated()` (or call `system.close()` on a synchronous thread) before exiting `main`.

Do not keep the only `ActorSystem` in a `static`. Nothing drops it, so the process exits while the system is still running and actors do not receive `PostStop`.

## Implement request-response messaging

When an actor needs a typed reply from another actor, include a `reply_to: ActorRef<Response>` field in the request message and adapt incoming responses with `ctx.message_adapter`:

```rust
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors},
};

struct Request {
  query: String,
  reply_to: ActorRef<Response>,
}

struct Response {
  result: String,
}

enum Command {
  Ask(String),
  GotResponse(Response),
}

fn requester(worker: ActorRef<Request>) -> Behavior<Command> {
  Behaviors::setup(move |ctx| {
    let worker = worker.clone();
    let reply_adapter = ctx.message_adapter(Command::GotResponse);
    Behaviors::receive_message(move |command| match command {
      Command::Ask(query) => {
        worker.tell(Request { query, reply_to: reply_adapter.clone() });
        Behaviors::same()
      }
      Command::GotResponse(_resp) => Behaviors::same(),
    })
  })
}
```

For bounded-timeout requests between actors, use `ctx.ask` or `ctx.ask_with_status` (`examples/examples/actor/typed/typed_actor_ask.rs` and `examples/examples/actor/typed/typed_actor_ask_with_status.rs`).

## Supervise failing actors

Use `Behaviors::try_receive_message` to return typed errors and attach recovery policies with `Behaviors::supervise`:

```rust
use std::{io, num::TryFromIntError, time::Duration};

use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors, SupervisorStrategy},
};

enum Command {
  Increment(i32),
  Read(ActorRef<u64>),
  Fail,
}

fn counter(count: u64) -> Behavior<Command> {
  Behaviors::try_receive_message(move |command| match command {
    Command::Increment(amount) => {
      let amount = u64::try_from(amount)?;
      let next = count.checked_add(amount).ok_or_else(|| io::Error::other("counter overflow"))?;
      Ok(counter(next))
    }
    Command::Read(reply_to) => {
      reply_to.tell(count);
      Ok(Behaviors::same())
    }
    Command::Fail => Err(io::Error::other("counter interrupted").into()),
  })
}

fn supervised_counter() -> Behavior<Command> {
  let restart = SupervisorStrategy::restart().with_limit(2, Duration::from_secs(10));
  Behaviors::supervise(counter(1))
    .on_failure::<io::Error>(restart)
    .on_failure::<TryFromIntError>(SupervisorStrategy::stop())
}
```

See `typed_supervision_strategies`, `typed_supervision_lifecycle`, `typed_supervision_backoff`, and `typed_supervision_bubbling` in [Examples](examples.md) for restart vs resume, child lifecycle signals, exponential backoff, and failure bubbling.

## Schedule actor timers and stash messages

### Timers

Wrap a behavior in `Behaviors::with_timers` to schedule keyed single-shot or periodic messages on a `TimerScheduler<T>`:

In `typed_timer_buncher`, the first item starts the timer. Only later items trigger a size check. With `max_size = 1`, the batch keeps the first item and any later arrivals until the original deadline. Use a size of at least two for size-triggered delivery.

```rust
use std::{num::NonZeroUsize, time::Duration};

use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors},
  timer::TimerScheduler,
};

#[derive(Clone)]
enum Command {
  Add(String),
  Timeout,
}

fn buncher(target: ActorRef<Vec<String>>, max_size: NonZeroUsize, after: Duration) -> Behavior<Command> {
  Behaviors::with_timers(move |timers: TimerScheduler<Command>| {
    collect(target.clone(), max_size, after, timers, Vec::new())
  })
}

fn collect(
  target: ActorRef<Vec<String>>,
  max_size: NonZeroUsize,
  after: Duration,
  timers: TimerScheduler<Command>,
  pending: Vec<String>,
) -> Behavior<Command> {
  Behaviors::try_receive_message(move |command| match command {
    Command::Add(item) => {
      let mut next = pending.clone();
      next.push(item);
      if pending.is_empty() {
        timers.start_single_timer("flush-batch", Command::Timeout, after)?;
      } else if next.len() == max_size.get() {
        timers.cancel("flush-batch");
        target.tell(next);
        return Ok(collect(target.clone(), max_size, after, timers.clone(), Vec::new()));
      }
      Ok(collect(target.clone(), max_size, after, timers.clone(), next))
    }
    Command::Timeout if !pending.is_empty() => {
      target.tell(pending.clone());
      Ok(collect(target.clone(), max_size, after, timers.clone(), Vec::new()))
    }
    Command::Timeout => Ok(Behaviors::unhandled()),
  })
}
```

### Stash buffers

Wrap a behavior in `Behaviors::with_stash` to buffer messages while an actor loads state or completes an asynchronous write, then replay them in FIFO order with `buffer.unstash_all(ctx, next_behavior)`:

```rust
use fraktor_actor_typed_kernel::{
  behavior::{Behavior, Behaviors},
  stash::StashBuffer,
};

fn loading<T: Clone + Send + 'static>(
  buffer: StashBuffer<T>,
  is_ready: fn(&T) -> bool,
  active: fn(StashBuffer<T>, T) -> Behavior<T>,
) -> Behavior<T> {
  Behaviors::receive(move |ctx, message| {
    if is_ready(&message) {
      let next = active(buffer.clone(), message);
      buffer.unstash_all(ctx, next)
    } else {
      buffer.stash(message);
      Behaviors::same()
    }
  })
}
```

Run `cargo run -p fraktor-examples --example typed_stash_buffer` for a full `DataAccess` example.

## Test typed actors

Add `fraktor-testkit-typed` under `[dev-dependencies]` to test typed actors in two modes:

- **Synchronous unit testing (`BehaviorTestKit` and `TestInbox`)**: step a `Behavior<T>` deterministically without starting a full `ActorSystem`, and inspect recorded `Effect` values (`Effect::Spawned`, `Effect::AskInitiated`, captured logs). See `examples/tests/typed_sync_testing.rs`.
- **Asynchronous runtime testing (`ActorTestKit` and `TestProbe`)**: run actors inside a real `ActorSystem` and assert replies with `probe.expect_message(...)`:

This excerpt uses the `echo` module from `examples/tests/typed_async_testing.rs`.

```rust
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, test_probe::TestProbe};

let mut test_kit = ActorTestKit::new("async-testing-named");
let pinger = test_kit.spawn_named(echo::behavior(), "ping");
let probe: TestProbe<echo::Pong> = test_kit.create_test_probe();

pinger.tell(echo::Ping { message: "hello".to_string(), response: probe.actor_ref().clone() });
probe.expect_message(echo::Pong { message: "hello".to_string() });

test_kit.shutdown_test_kit();
```

Run both test suites with `cargo test -p fraktor-examples --test integration typed_sync_testing::` and `cargo test -p fraktor-examples --test integration typed_async_testing::`.

## Build a reactive stream

Streams run on actors. Start a `StreamSupervisor` in an `ActorSystem` and give it to the `StreamMaterializer`. Without a supervisor, `run` and `run_with` return an error.

Connect `Source::from_vec` through a `Flow` to `Sink::as_publisher(false)`. The resulting publisher accepts one subscriber and rejects a second subscription.

`CollectingSubscriber` is in `examples/examples/stream/classic/stream_quickstart_sample.rs`. Its `request` runs the actors of the system with `run_until_idle` before and after it signals the demand. After `request(2)`, the stream has delivered `10` and `20`.

```rust
use std::sync::Arc;
use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_stream_kernel::kernel::{
  boundary::Publisher,
  dsl::{Flow, Sink, Source},
  materializer::StreamMaterializer,
  stage_actor::StreamSupervisor,
};

let mut system = ActorSystem::new("quickstart", Arc::new(ChannelBoundary::new()));
let supervisor = StreamSupervisor::start(&system)?;
let mat = StreamMaterializer::defaults().with_supervisor(&supervisor);

let source = Source::from_vec(vec![1_i32, 2, 3, 4]).via(Flow::from_function(|value: i32| value * 10));
let publisher = source.run_with(&Sink::as_publisher(false), &mat)?;
let subscriber = Arc::new(CollectingSubscriber::default());
publisher.subscribe(subscriber.clone());
subscriber.request(2, &mut system);
println!("{subscriber}"); // items=[10, 20] completed=false error=None
mat.shutdown();
```

Run `cargo run -p fraktor-examples --example stream_quickstart_sample` to see the full example. It requests two more elements and prints `items=[10, 20, 30, 40] completed=true`.

## Choose a remote transport

Use `fraktor_remote::StdRemoteBundle` for synchronous TCP. For asynchronous TCP, enable `tokio` on `fraktor-remote` and use `fraktor_remote::TokioRemoteBundle`. The `tokio` feature on `fraktor-actor` controls actor execution separately. For tests without sockets, use `fraktor_remote_testkit::FakeTransport`.

## Verify `no_std` embedded compatibility

These commands check the sample library for the embedded target and run its test on the host.

```sh
cargo check -p fraktor-examples --no-default-features --target thumbv7em-none-eabihf
cargo test -p fraktor-examples --test no_std_minimal_test
```

To check your own code, run this in your workspace. Replace `my-app` with your Cargo package name.

```sh
cargo check -p my-app --no-default-features --target thumbv7em-none-eabihf
```

See `examples/examples/actor/adaptor/custom_port_minimal.rs` for an example that supplies a custom `fraktor-actor-port` virtual clock and manual drive loop.
