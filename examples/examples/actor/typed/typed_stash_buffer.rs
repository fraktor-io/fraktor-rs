// SPDX-License-Identifier: Apache-2.0

//! Typed `StashBuffer` example modeled after Pekko's `DataAccess`.
//!
//! Teaches:
//! - Creating a bounded `StashBuffer` with `Behaviors::with_stash`
//! - Stashing incoming commands while loading initial state or persisting updates
//! - Replaying stashed commands in FIFO order with `StashBuffer::unstash_all`
//!
//! Pekko v2.0.0 source:
//! `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/StashDocSpec.scala`
//! (`#stashing`)
//!
//! Run:
//! `cargo run -p fraktor-examples --example typed_stash_buffer`

use std::io::{self, Write};

use fraktor_actor_kernel::kernel::actor::actor_system::configuration::LoggingSettings;
use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors, PartialReceive},
  stash::StashBuffer,
};
use fraktor_examples::run_example;
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

#[derive(Clone, Debug, PartialEq, Eq)]
struct Done;

#[derive(Clone)]
enum Command {
  Get(ActorRef<String>),
  Save { value: String, reply_to: ActorRef<Done> },
  InitialState(String),
  SaveSuccess,
}

fn data_access(events: ActorRef<String>) -> Behavior<Command> {
  Behaviors::with_stash(100, move |buffer| loading(buffer, events.clone()))
}

fn loading(buffer: StashBuffer<Command>, events: ActorRef<String>) -> Behavior<Command> {
  Behaviors::receive(move |ctx, message| match message {
    | Command::InitialState(value) => {
      events.tell(format!("loading: stashed={}", buffer.size()));
      buffer.unstash_all(ctx, active(buffer.clone(), value, events.clone()))
    },
    | other => {
      let _stashed = buffer.stash(other);
      Behaviors::same()
    },
  })
}

fn active(buffer: StashBuffer<Command>, state: String, events: ActorRef<String>) -> Behavior<Command> {
  Behaviors::receive_message_partial(move |message| match message {
    | Command::Get(reply_to) => {
      reply_to.tell(state.clone());
      PartialReceive::Handled(Behaviors::same())
    },
    | Command::Save { value, reply_to } => {
      PartialReceive::Handled(saving(buffer.clone(), value, reply_to, events.clone()))
    },
    | other @ (Command::InitialState(_) | Command::SaveSuccess) => PartialReceive::Unhandled(other),
  })
}

fn saving(
  buffer: StashBuffer<Command>,
  pending_state: String,
  reply_to: ActorRef<Done>,
  events: ActorRef<String>,
) -> Behavior<Command> {
  Behaviors::receive(move |ctx, message| match message {
    | Command::SaveSuccess => {
      events.tell(format!("saving: stashed={}", buffer.size()));
      reply_to.tell(Done);
      buffer.unstash_all(ctx, active(buffer.clone(), pending_state.clone(), events.clone()))
    },
    | other => {
      let _stashed = buffer.stash(other);
      Behaviors::same()
    },
  })
}

fn run(out: &mut dyn Write) -> io::Result<()> {
  let setup = ActorSystemSetup::empty().and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
  let mut testkit = ActorTestKit::with_setup("typed-stash-buffer", setup);
  let events = testkit.create_test_probe::<String>();
  let get_probe = testkit.create_test_probe::<String>();
  let save_probe = testkit.create_test_probe::<Done>();

  let actor = testkit.spawn_named(data_access(events.actor_ref().clone()), "data-access-17");

  actor.tell(Command::Get(get_probe.actor_ref().clone()));
  actor.tell(Command::InitialState("TheValue".to_string()));
  writeln!(out, "{}", events.receive_message())?;
  writeln!(out, "get after initial load: {}", get_probe.receive_message())?;

  actor.tell(Command::Save { value: "UpdatedValue".to_string(), reply_to: save_probe.actor_ref().clone() });
  actor.tell(Command::Get(get_probe.actor_ref().clone()));
  actor.tell(Command::SaveSuccess);
  writeln!(out, "{}", events.receive_message())?;
  writeln!(out, "save: {:?}", save_probe.receive_message())?;
  writeln!(out, "get after save: {}", get_probe.receive_message())?;

  actor.tell(Command::Get(get_probe.actor_ref().clone()));
  writeln!(out, "get while active: {}", get_probe.receive_message())?;

  testkit.shutdown_test_kit();
  Ok(())
}

fn main() -> io::Result<()> {
  run_example(run)
}
