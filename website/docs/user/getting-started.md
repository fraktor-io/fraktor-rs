# Getting started

English | [日本語](getting-started.ja.md)

This tutorial walks you through creating a small typed actor application with `fraktor-rs` and running the built-in examples.

## Prerequisites

- Stable Rust 1.95 or later (the workspace declares `rust-version = "1.95"`)
- Git

## Add dependencies

Create a new binary crate and add `fraktor-actor-typed` and `fraktor-actor-typed-kernel`. The dependencies below take both from Git, which follows `main`. The released versions are on crates.io as [`fraktor-actor-typed`](https://crates.io/crates/fraktor-actor-typed) ([docs.rs](https://docs.rs/fraktor-actor-typed/latest/fraktor_actor_typed/)) and [`fraktor-actor-typed-kernel`](https://crates.io/crates/fraktor-actor-typed-kernel) ([docs.rs](https://docs.rs/fraktor-actor-typed-kernel/latest/fraktor_actor_typed_kernel/)).

```sh
cargo new fraktor-hello
cd fraktor-hello
```

Replace the empty `[dependencies]` section in `Cargo.toml` with the following:

```toml
[dependencies]
fraktor-actor-typed = { git = "https://github.com/fraktor-io/fraktor-rs" }
fraktor-actor-typed-kernel = { git = "https://github.com/fraktor-io/fraktor-rs" }
```

`fraktor-actor-typed` enables the `std` feature by default, which links `fraktor-actor`, registers `StdRuntimeSetup` as the default runtime, and enables the standard-library execution host.

## Write a typed actor program

Replace `src/main.rs` with the following program. It defines a `greeter` actor that replies to a typed `ActorRef<Greeted>`, spawns `greeter` and `bot` inside the guardian behavior with `Behaviors::setup`, watches `bot` so the guardian stops once the reply arrives, and starts the system with `ActorSystem::create`.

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

fn main() -> Result<(), Box<dyn Error>> {
  let guardian = Behaviors::setup(|ctx| {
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
  });

  let system = ActorSystem::create(guardian, "hello")?;
  system.tell(String::from("fraktor"));
  system.when_terminated().try_await_result(Duration::from_secs(5))?;
  Ok(())
}
```

## Run the program

Execute the binary with Cargo:

```sh
cargo run
```

The application writes these two lines to standard output:

```text
Hello, fraktor!
Greeting confirmed for fraktor.
```

You may also see one timestamped `CoordinatedShutdown` INFO line on standard output after these messages when the guardian stops and triggers shutdown.

Here is what each step in `main` does:

1. `use fraktor_actor_typed as _;` links the `fraktor-actor-typed` bundle so the default `std` runtime and execution host are present in the binary.
2. `ActorSystem::create(guardian, "hello")?` starts the typed actor system on the default `std` thread pool. You do not drive it manually.
3. `system.tell` delivers a `String` message to the guardian, which forwards a `Greet` message to `greeter`.
4. When `bot` receives `Greeted` and returns `Behaviors::stopped()`, the guardian receives `Signal::Terminated(_)` and stops, which terminates the system.
5. `system.when_terminated().try_await_result(...)` waits until shutdown finishes before `main` exits.

To select a different runtime (such as `TokioRuntimeSetup` or `ManualRuntimeSetup`), pass it to `ActorSystem::create_with_setup`. See [Guides](guides.md) for all runtime setups.

## Classic actor quickstart

To use the classic actor API directly, depend on `fraktor-actor` and `fraktor-actor-kernel` and import types from their defining crate paths:

```toml
[dependencies]
fraktor-actor = { git = "https://github.com/fraktor-io/fraktor-rs" }
fraktor-actor-kernel = { git = "https://github.com/fraktor-io/fraktor-rs" }
```

```rust
use std::{error::Error, time::Duration};

use fraktor_actor as _;
use fraktor_actor_kernel::kernel::{
  actor::{actor_system::ActorSystem, supervision::ActorError, Actor, ActorContext, Props},
  message::Message,
};

struct Greeter;

impl Actor for Greeter {
  fn receive(&mut self, ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(name) = message.downcast_ref::<String>() {
      println!("Hello, {name}!");
      ctx.sender().tell(format!("greeted:{name}"), ctx.self_ref());
    }
    Ok(())
  }
}

fn main() -> Result<(), Box<dyn Error>> {
  let mut system = ActorSystem::create("hello-classic")?;
  let greeter = system.actor_of(Props::new(|| Greeter));
  let reply = greeter
    .ask(String::from("fraktor"))
    .try_await_result(Duration::from_secs(5))?;
  if let Some(text) = reply.downcast_ref::<String>() {
    println!("{text}");
  }
  system.terminate().try_await_result(Duration::from_secs(5))?;
  Ok(())
}
```

Pass a setup (such as `TokioRuntimeSetup` or `ManualRuntimeSetup`) to `ActorSystem::create_with_setup("hello-classic", setup)` to run the same classic actors on another runtime.

## Run repository examples

If you clone the `fraktor-rs` repository, you can run any example in the `fraktor-examples` crate directly.

```sh
git clone https://github.com/fraktor-io/fraktor-rs.git
cd fraktor-rs
```

Run the typed Hello World example:

```sh
cargo run -p fraktor-examples --example typed_intro_hello_world
```

Expected output:

```text
Hello World!
Greeting 1 for World
Hello World!
Greeting 2 for World
Hello World!
Greeting 3 for World
Hello Pekko!
Greeting 1 for Pekko
Hello Pekko!
Greeting 2 for Pekko
Hello Pekko!
Greeting 3 for Pekko
```

Run the reactive stream quickstart example:

```sh
cargo run -p fraktor-examples --example stream_quickstart_sample
```

Expected output:

```text
single: items=[42] completed=true error=None
flow(scale-x10) after request(2): items=[10, 20] completed=false error=None
flow(scale-x10) after request(2): items=[10, 20, 30, 40] completed=true error=None
failing: items=[7, 8] completed=false error=Some("upstream boom")
materializer: is_shutdown=true retained=0
```

## Next steps

- Read [Concepts](concepts.md) to understand typed actors, supervision, the Port & Adaptor boundary, and reactive streams.
- Follow [Guides](guides.md) for task-oriented recipes covering `std` and `tokio` adaptors, supervision, timers, stashing, and testing.
- Browse [Examples](examples.md) for the full catalog of runnable examples in `fraktor-examples`.
- Consult [API reference](api-reference.md) for workspace crates, module paths, and rustdoc instructions.
