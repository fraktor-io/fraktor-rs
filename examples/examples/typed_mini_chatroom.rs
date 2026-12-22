// SPDX-License-Identifier: Apache-2.0

//! Typed chat room mini-application (`ChatRoom`, `Session`, `Gabbler`, `Main`).
//!
//! Teaches:
//! - Separating public protocol commands from internal actor commands
//! - Spawning per-session child actors and broadcasting posted messages
//! - Watching a child actor and shutting down the system on `Signal::Terminated`
//! - Verifying behaviors with `BehaviorTestKit` and `ActorTestKit` / `TestProbe`
//!
//! The actors live in `fraktor_examples::typed_mini_chatroom`, so this example and its tests run the same code.
//!
//! Origin:
//! Pekko v2.0.0 `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/IntroSpec.scala`
//! (`#chatroom-protocol`, `#chatroom-behavior`, `#chatroom-gabbler`, `#chatroom-main`)
//!
//! Run:
//! `cargo run -p fraktor-examples --example typed_mini_chatroom`

use std::{
  io::{self, Write},
  sync::{Arc, Mutex},
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::LoggingSettings;
use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_typed::{
  actor_system::ActorSystem,
  behavior::{Behavior, Behaviors, Signal},
};
use fraktor_examples::{
  run_example,
  typed_mini_chatroom::{ChatRoom, Gabbler, RoomCommand},
};

fn main_behavior(log: Arc<Mutex<Vec<String>>>) -> Behavior<()> {
  Behaviors::setup(move |ctx| {
    let room = ctx.spawn(ChatRoom::behavior(), "chatroom");
    let gabbler_ref = ctx.spawn(Gabbler::behavior(Arc::clone(&log)), "gabbler");
    ctx.watch(&gabbler_ref);
    room.tell(RoomCommand::GetSession { screen_name: String::from("ol' Gabbler"), reply_to: gabbler_ref });

    Behaviors::receive_signal(|_, signal| match signal {
      | Signal::Terminated(_) => Behaviors::stopped(),
      | _ => Behaviors::unhandled(),
    })
  })
}

fn run(out: &mut dyn Write) -> io::Result<()> {
  let log = Arc::new(Mutex::new(Vec::new()));
  let setup = ActorSystemSetup::empty().and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
  let system =
    ActorSystem::with_setup(main_behavior(Arc::clone(&log)), "ChatRoomDemo", Arc::new(ChannelBoundary::new()), setup);
  system.classic().downgrade().run_until_idle();
  system
    .when_terminated()
    .await_result(Duration::from_secs(5))
    .map_err(|err| io::Error::other(format!("chat room system termination failed: {err:?}")))?;

  let lines = log.lock().map_err(|_| io::Error::other("chat room log lock poisoned"))?;
  for line in lines.iter() {
    writeln!(out, "{line}")?;
  }
  Ok(())
}

fn main() -> io::Result<()> {
  run_example(run)
}
