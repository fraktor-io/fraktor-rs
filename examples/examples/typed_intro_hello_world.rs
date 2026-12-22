// SPDX-License-Identifier: Apache-2.0

//! Typed actor introduction: `HelloWorld`, `HelloWorldBot`, and `HelloWorldMain`.
//!
//! Teaches:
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
  sync::{Arc, Mutex},
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::LoggingSettings;
use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_typed::actor_system::ActorSystem;

use fraktor_examples::run_example;
type Transcript = Arc<Mutex<Vec<String>>>;

fn record(transcript: &Transcript, line: String) {
  if let Ok(mut lines) = transcript.lock() {
    lines.push(line);
  }
}

mod hello_world {
  use fraktor_actor_typed::{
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
  use fraktor_actor_typed::behavior::{Behavior, Behaviors};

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
  use fraktor_actor_typed::behavior::{Behavior, Behaviors};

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

fn run(out: &mut dyn Write) -> io::Result<()> {
  let transcript: Transcript = Arc::new(Mutex::new(Vec::new()));
  let setup = ActorSystemSetup::empty().and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
  let system: ActorSystem<hello_world_main::SayHello> = ActorSystem::with_setup(
    hello_world_main::behavior(Arc::clone(&transcript)),
    "hello",
    Arc::new(ChannelBoundary::new()),
    setup,
  );

  system.tell(hello_world_main::SayHello { name: "World".to_string() });
  system.classic().downgrade().run_until_idle();

  system.tell(hello_world_main::SayHello { name: "Pekko".to_string() });
  system.classic().downgrade().run_until_idle();

  let terminated = system.terminate();
  system.classic().downgrade().run_until_idle();
  terminated
    .await_result(Duration::from_secs(5))
    .map_err(|err| io::Error::other(format!("typed actor system termination failed: {err:?}")))?;

  let lines = transcript.lock().map_err(|_| io::Error::other("transcript lock poisoned"))?;
  for line in lines.iter() {
    writeln!(out, "{line}")?;
  }
  Ok(())
}

fn main() -> io::Result<()> {
  run_example(run)
}
