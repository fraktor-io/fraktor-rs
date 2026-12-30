# Guides

English | [日本語](guides.ja.md)

These how-to guides show how to accomplish common application tasks in `fraktor-rs`. Every snippet matches the current workspace APIs and runnable examples under `examples/`.

## Choose an execution adaptor (`std` vs `tokio`)

The actor kernel runs on whichever adaptor your binary wires.

### Run on threads of the standard library

`ActorSystem::create` starts a system that runs on threads of its own. You do not drive it, and `run_until_idle` and `run_one` panic on it.

```rust
use std::time::Duration;

use fraktor_actor_typed as _;
use fraktor_actor_typed_kernel::{actor_system::ActorSystem, behavior::Behaviors};

let guardian = Behaviors::receive_message(|name: String| {
  println!("Hello, {name}!");
  Behaviors::stopped()
});
let system = ActorSystem::create(guardian, "hello").expect("the system starts");
system.tell(String::from("fraktor"));
system.when_terminated().await_result(Duration::MAX);
```

The `std` feature of `fraktor-actor`, which is on by default, registers this runtime when the crate is linked into the binary. A program that names only kernel types must link the bundle with one line. Without it the program does not link, because the execution host is missing.

| API | Import | Bundle link |
| :--- | :--- | :--- |
| Classic | `use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;` | `use fraktor_actor as _;` |
| Typed | `use fraktor_actor_typed_kernel::actor_system::ActorSystem;` | `use fraktor_actor_typed as _;` |

To choose another runtime, pass its setup to `ActorSystem::create_with_setup`. The `tokio` feature does not change the default.

### Run synchronously with `fraktor-actor-adaptor-std`

Use `ChannelBoundary` and `SystemClock` when your application drives the actor system from standard threads:

```rust
use std::sync::Arc;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::SystemClock;
use fraktor_actor_kernel::kernel::actor::{
  actor_system::ActorSystem, logging::LogLevel, setup::ActorSystemSetup, LoggingSettings,
};

let setup = ActorSystemSetup::empty().and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
let mut system = ActorSystem::with_setup("adaptor-std-hello", Arc::new(ChannelBoundary::new()), setup);
system.set_clock(Arc::new(SystemClock::new()));
system.attach_wait_driver();
```

Run the complete example with `cargo run -p fraktor-examples --example adaptor_std_hello`.

### Run on Tokio with `fraktor-actor-adaptor-tokio`

Enable the `tokio` feature on `fraktor-actor` and start the system with `ActorSystem::create_with_setup` and a `TokioRuntimeSetup`:

```rust
use std::time::Duration;

use fraktor_actor::adaptor::TokioRuntimeSetup;
use fraktor_actor_kernel::kernel::actor::{
  actor_system::{configuration::LoggingSettings, ActorSystem}, logging::LogLevel, setup::ActorSystemSetup,
};
use fraktor_examples::adaptor_greeter::{AdaptorGreeterActor, GreeterCommand, GreeterReply};
use tokio::{runtime::Builder, time::timeout};

fn main() -> std::io::Result<()> {
  let limit = Duration::from_secs(5);
  let executor = Builder::new_current_thread().enable_time().build()?;
  let setup = ActorSystemSetup::empty()
    .and(LoggingSettings::defaults().with_log_level(LogLevel::Off))
    .with_setup(TokioRuntimeSetup::new(executor.handle().clone()));
  let mut system = ActorSystem::create_with_setup("adaptor-tokio-hello", setup).expect("the system starts");
  let greeter = system.actor_of(AdaptorGreeterActor::props());

  let (answer, termination) = executor.block_on(async {
    greeter.tell(GreeterCommand::RecordHello("fraktor".into()), system.dead_letters());
    let answer = timeout(limit, greeter.ask(GreeterCommand::AskGreeting("fraktor".into()))).await;
    let termination = timeout(limit, system.terminate()).await;
    (answer, termination)
  });
  executor.shutdown_timeout(limit);
  termination.expect("termination timed out");
  let message = answer.expect("ask timed out").expect("ask failed");
  let reply = message.downcast_ref::<GreeterReply>().expect("unexpected reply");
  println!("adaptor=tokio");
  println!("tell={}", reply.last_hello);
  println!("ask={}", reply.greeting);
  Ok(())
}
```

Nobody has to drive the system. On a current-thread runtime, or one with a single worker, the default dispatcher runs its actors on threads of its own that have entered the runtime. On a multi-thread runtime with two or more workers, the actors run on those workers, several at a time. An actor can use Tokio, for example `tokio::spawn`, on both. Wait for the end of the system even if the request times out. Run the repository example with `cargo run -p fraktor-examples --example adaptor_tokio_hello --features tokio`.

## Keep the process running until the system ends

A Rust process ends when `main` returns, even if an actor system still runs on its own threads. Decide in `main` how long the process lives.

To run until the system ends by itself, for example because its guardian stops, wait at the end of `main`:

```rust
use std::time::Duration;

system.when_terminated().await_result(Duration::MAX);
```

The dispatchers need their own threads, such as those of a `ForkJoinExecutorFactory`, because this wait drives the system only after `attach_wait_driver`. On Tokio, use `executor.block_on(system.when_terminated())` instead.

A failure of the root guardian `/` itself, such as a `Kill` sent to it, stops every actor, but `when_terminated` never completes, as in Pekko. A failure of your own guardian or of any other actor does not have this effect.

To end the system when `main` returns, let `main` own the `ActorSystem`. Dropping the value terminates the system and waits for its end. On Tokio the drop does not wait, so wait for `terminate()` before `main` returns.

Do not keep the only `ActorSystem` value in a `static`. Nothing drops it, so the process ends while the system still runs, and its actors do not receive `PostStop`.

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
