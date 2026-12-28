// SPDX-License-Identifier: Apache-2.0

//! Typed FSM example modeled after Pekko's `Buncher`.
//!
//! Teaches:
//! - Representing FSM states (`idle`, `active`) as functions returning `Behavior<Event>`
//! - Carrying typed state data (`Uninitialized`, `Todo`) across behavior transitions
//! - Leaving unsupported events unhandled with `Behaviors::unhandled`
//! - Flushing accumulated items explicitly without timers (`Behaviors::with_timers` is out of scope)
//!
//! Pekko v2.0.0 source:
//! `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/FSMDocSpec.scala`
//! (`#simple-events`, `#simple-state`, `#storing-state`)
//!
//! Run:
//! `cargo run -p fraktor-examples --example typed_fsm_buncher`

use std::io::{self, Write};

use fraktor_actor_kernel::kernel::actor::actor_system::configuration::LoggingSettings;
use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors, PartialReceive},
};
use fraktor_examples::run_example;
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

#[derive(Debug, PartialEq, Eq)]
struct Batch(Vec<i32>);

enum Event {
  SetTarget(ActorRef<Batch>),
  Queue(i32),
  Flush,
}

#[derive(Clone)]
struct Todo {
  target: ActorRef<Batch>,
  queue: Vec<i32>,
}

#[derive(Clone)]
enum Data {
  Uninitialized,
  Todo(Todo),
}

fn buncher() -> Behavior<Event> {
  idle(Data::Uninitialized)
}

fn idle(data: Data) -> Behavior<Event> {
  Behaviors::receive_message(move |message| match (message, &data) {
    | (Event::SetTarget(target), Data::Uninitialized) => idle(Data::Todo(Todo { target, queue: Vec::new() })),
    | (Event::Queue(item), Data::Todo(todo)) => {
      let mut next = todo.clone();
      next.queue.push(item);
      active(next)
    },
    | _ => Behaviors::unhandled(),
  })
}

fn active(data: Todo) -> Behavior<Event> {
  Behaviors::receive_message_partial(move |message| match message {
    | Event::Flush => {
      data.target.tell(Batch(data.queue.clone()));
      PartialReceive::Handled(idle(Data::Todo(Todo { target: data.target.clone(), queue: Vec::new() })))
    },
    | Event::Queue(item) => {
      let mut next = data.clone();
      next.queue.push(item);
      PartialReceive::Handled(active(next))
    },
    | set_target @ Event::SetTarget(_) => PartialReceive::Unhandled(set_target),
  })
}

fn run(out: &mut dyn Write) -> io::Result<()> {
  let setup = ActorSystemSetup::empty().and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
  let mut testkit = ActorTestKit::with_setup("typed-fsm-buncher", setup);
  let actor = testkit.spawn_named(buncher(), "buncher");
  let probe = testkit.create_test_probe::<Batch>();

  actor.tell(Event::SetTarget(probe.actor_ref().clone()));
  actor.tell(Event::Queue(42));
  actor.tell(Event::Queue(43));
  actor.tell(Event::Flush);
  let first = probe.receive_message();
  writeln!(out, "batch: {:?}", first.0)?;

  actor.tell(Event::Queue(44));
  actor.tell(Event::Flush);
  let second = probe.receive_message();
  writeln!(out, "batch: {:?}", second.0)?;

  actor.tell(Event::Queue(45));
  actor.tell(Event::Flush);
  let third = probe.receive_message();
  writeln!(out, "batch: {:?}", third.0)?;

  testkit.shutdown_test_kit();
  Ok(())
}

fn main() -> io::Result<()> {
  run_example(run)
}
