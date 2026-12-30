// SPDX-License-Identifier: Apache-2.0

//! Typed actor introduction: `HelloWorld`, `HelloWorldBot`, and `HelloWorldMain`.
//!
//! Teaches:
//! - Starting a typed `ActorSystem` on the default `std` runtime with `ActorSystem::create_with_setup` (no explicit runtime setup)
//! - Defining typed message protocols with `ActorRef<T>` reply addresses
//! - Passing state across messages in functional style (`hello_world_bot`)
//! - Spawning child actors inside `Behaviors::setup` and running a typed `ActorSystem`
//!
//! Pekko v2.0.0 reference:
//! - `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/IntroSpec.scala`
//!   (`#hello-world-actor`, `#hello-world-bot`, `#hello-world-main`)
//!
//! Run:
//! `cargo run -p fraktor-examples --example typed_intro_hello_world`

use std::{
  io::{self, Write},
  sync::mpsc,
  time::Duration,
};

use fraktor_actor_kernel::kernel::actor::{actor_system::configuration::LoggingSettings, logging::LogLevel};
use fraktor_actor_typed as _;
use fraktor_actor_typed_kernel::actor_system::ActorSystem;
use fraktor_examples::run_example;

const OPERATION_TIMEOUT: Duration = Duration::from_secs(5);

type Transcript = mpsc::Sender<String>;

fn record(transcript: &Transcript, line: String) {
  let _sent = transcript.send(line);
}

mod hello_world {
  use fraktor_actor_typed_kernel::{
    actor_ref::ActorRef,
    behavior::{Behavior, Behaviors},
  };

  use super::{record, Transcript};

  pub(super) struct Greet {
    pub(super) whom: String,
    pub(super) reply_to: ActorRef<Greeted>,
  }

  pub(super) struct Greeted {
    pub(super) whom: String,
    pub(super) from: ActorRef<Greet>,
  }

  pub(super) fn behavior(transcript: Transcript) -> Behavior<Greet> {
    Behaviors::receive(move |ctx, message: Greet| {
      record(&transcript, format!("Hello {}!", message.whom));
      message.reply_to.tell(Greeted { whom: message.whom, from: ctx.self_ref() });
      Behaviors::same()
    })
  }
}

mod hello_world_bot {
  use fraktor_actor_typed_kernel::behavior::{Behavior, Behaviors};

  use super::{hello_world, record, Transcript};

  pub(super) fn behavior(max: usize, transcript: Transcript) -> Behavior<hello_world::Greeted> {
    bot(0, max, transcript)
  }

  fn bot(greeting_counter: usize, max: usize, transcript: Transcript) -> Behavior<hello_world::Greeted> {
    Behaviors::receive(move |ctx, message: hello_world::Greeted| {
      let n = greeting_counter + 1;
      record(&transcript, format!("Greeting {n} for {}", message.whom));
      if n == max {
        Behaviors::stopped()
      } else {
        message.from.tell(hello_world::Greet { whom: message.whom, reply_to: ctx.self_ref() });
        bot(n, max, transcript.clone())
      }
    })
  }
}

mod hello_world_main {
  use fraktor_actor_typed_kernel::behavior::{Behavior, Behaviors};

  use super::{hello_world, hello_world_bot, Transcript};

  pub(super) struct SayHello {
    pub(super) name: String,
  }

  pub(super) fn behavior(transcript: Transcript) -> Behavior<SayHello> {
    Behaviors::setup(move |ctx| {
      let greeter = ctx.spawn(hello_world::behavior(transcript.clone()), "greeter");
      let bot_transcript = transcript.clone();
      Behaviors::receive(move |msg_ctx, message: SayHello| {
        let reply_to = msg_ctx.spawn(hello_world_bot::behavior(3, bot_transcript.clone()), &message.name);
        greeter.tell(hello_world::Greet { whom: message.name, reply_to });
        Behaviors::same()
      })
    })
  }
}

fn recv_lines(rx: &mpsc::Receiver<String>, count: usize, out: &mut dyn Write) -> io::Result<()> {
  for _ in 0..count {
    let line = rx
      .recv_timeout(OPERATION_TIMEOUT)
      .map_err(|err| io::Error::other(format!("timed out waiting for greeting line: {err}")))?;
    writeln!(out, "{line}")?;
  }
  Ok(())
}

fn run(out: &mut dyn Write) -> io::Result<()> {
  let (tx, rx) = mpsc::channel();
  let logging = LoggingSettings::defaults().with_log_level(LogLevel::Off);
  let system: ActorSystem<hello_world_main::SayHello> =
    ActorSystem::create_with_setup(hello_world_main::behavior(tx), "hello", logging)
      .map_err(|err| io::Error::other(format!("failed to start the typed actor system: {err}")))?;

  system.tell(hello_world_main::SayHello { name: "World".to_string() });
  recv_lines(&rx, 6, out)?;

  system.tell(hello_world_main::SayHello { name: "Pekko".to_string() });
  recv_lines(&rx, 6, out)?;

  system
    .terminate()
    .try_await_result(OPERATION_TIMEOUT)
    .map_err(|err| io::Error::other(format!("typed actor system termination failed: {err}")))?;
  Ok(())
}

fn main() -> io::Result<()> {
  run_example(run)
}
