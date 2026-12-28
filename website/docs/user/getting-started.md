# Getting started

English | [日本語](getting-started.ja.md)

This tutorial walks you through creating a small typed actor application with `fraktor-rs` and running the built-in examples.

## Prerequisites

- Stable Rust 1.95 or later (the workspace declares `rust-version = "1.95"`)
- Git

## Add dependencies

The `fraktor-rs` crates are not published to crates.io yet (`publish = false`). Create a new binary crate and add `fraktor-actor` and `fraktor-actor-typed-kernel` from Git.

```sh
cargo new fraktor-hello
cd fraktor-hello
```

Replace the empty `[dependencies]` section in `Cargo.toml` with the following:

```toml
[dependencies]
fraktor-actor = { git = "https://github.com/fraktor-io/fraktor-rs" }
fraktor-actor-typed-kernel = { git = "https://github.com/fraktor-io/fraktor-rs" }
```

`fraktor-actor` enables the `std` feature by default, which links `fraktor-actor-adaptor-std` and supplies the standard-library execution host and `ChannelBoundary`.

## Write a typed actor program

Replace `src/main.rs` with the following program. It defines a `greeter` actor that replies to a typed `ActorRef<Greeted>`, spawns both `greeter` and `bot` inside the guardian behavior with `Behaviors::setup`, sends a greeting through `ActorSystem::tell`, and shuts the system down.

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

## Run the program

Execute the binary with Cargo:

```sh
cargo run
```

The application itself writes these two lines to standard output.

```text
Hello, fraktor!
Greeting confirmed for fraktor.
```

You may also see one timestamped `CoordinatedShutdown` INFO line on standard output after these messages. When `system.terminate()` starts shutdown, the runtime logs `ActorSystemTerminateReason` as the reason.

Here is what each call in `main` does:

1. `ActorSystem::new` starts the typed actor system with `guardian` on `ChannelBoundary`.
2. `system.tell` delivers a `String` message to the guardian.
3. `system.run_until_idle` drives pending deliveries on the calling thread until the mailbox queues are empty.
4. `system.terminate` initiates shutdown, and the second `system.run_until_idle` drains termination signals.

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
