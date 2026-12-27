// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! A panic in a callback of a classic persistent actor ends the step of the actor as an exception
//! does (`Eventsourced.scala:855-857,886-891,913-918,947-959`), whatever its supervisor decides.

use std::panic::panic_any;

use fraktor_actor_kernel::kernel::actor::{
  actor_ref::ActorRef,
  supervision::{Directive, FailureCause, SupervisorStrategy},
};

use super::*;

type Log = Arc<Mutex<Vec<String>>>;

/// The payload of every panic, which the supervisor must still see as it is.
#[derive(Debug)]
struct Boom;

/// A command of [`PanickingActor`]. The handler of event `e` panics when `e` starts with `boom`.
#[derive(Clone, Copy)]
enum Step {
  Persist(&'static str),
  PersistAsync(&'static str),
  Defer(&'static str),
  DeferAsync(&'static str),
  /// Persists `nested` from the handler of the event before it panics.
  PersistThenNest(&'static str),
  /// Panics in the command handler, after what the command has persisted.
  Panic,
}

struct PanickingActor(Log);

impl PanickingActor {
  /// The handler of `expected`, which notes the event that it really got.
  fn handler(
    expected: &'static str,
  ) -> impl FnOnce(&mut Self, &mut CommandContext<'_, '_, Self>, Message) -> Result<(), ActorError> + Send + 'static {
    move |this, _, event| {
      let event = event.downcast_ref::<String>().expect("an event");
      this.0.lock().expect("log").push(format!("{expected}<-{event}"));
      if expected.starts_with("boom") {
        panic_any(Boom);
      }
      Ok(())
    }
  }
}

impl PersistentActorBehavior for PanickingActor {
  fn persistence_id(&self) -> &str {
    "panicking"
  }

  fn receive_recover(&mut self, _: &mut RecoveryContext<'_, '_, Self>, _: RecoveryEvent) -> Result<(), ActorError> {
    Ok(())
  }

  fn receive_command(&mut self, ctx: &mut CommandContext<'_, '_, Self>, message: Message) -> Result<(), ActorError> {
    for step in message.downcast_ref::<Vec<Step>>().expect("steps") {
      match *step {
        | Step::Persist(event) => ctx.persist(Message::new(event.to_string()), Self::handler(event))?,
        | Step::PersistAsync(event) => ctx.persist_async(Message::new(event.to_string()), Self::handler(event))?,
        | Step::Defer(event) => ctx.defer(self, Message::new(event.to_string()), Self::handler(event))?,
        | Step::DeferAsync(event) => ctx.defer_async(self, Message::new(event.to_string()), Self::handler(event))?,
        | Step::PersistThenNest(event) => ctx.persist(Message::new(event.to_string()), move |this, ctx, message| {
          ctx.persist(Message::new("nested".to_string()), Self::handler("nested"))?;
          Self::handler(event)(this, ctx, message)
        })?,
        | Step::Panic => panic_any(Boom),
      }
    }
    Ok(())
  }
}

/// Decides `directive` for a failure that is a [`Boom`], and stops the child for any other.
struct Supervisor {
  log: Log,
  child: Arc<Mutex<Option<ActorRef>>>,
  directive: Directive,
}

impl Actor for Supervisor {
  fn pre_start(&mut self, ctx: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let log = Arc::clone(&self.log);
    let props = EventsourcedActor::props(move || PanickingActor(Arc::clone(&log)));
    *self.child.lock().expect("child") = Some(ctx.actor_of(props, "persistent").expect("child"));
    Ok(())
  }

  fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    let directive = self.directive;
    SupervisorStrategy::one_for_one(3).with_decider(
      move |_: &ActorRef, cause: &FailureCause| {
        if cause.is::<Boom>() {
          directive
        } else {
          Directive::Stop
        }
      },
    )
  }
}

/// Sends `commands` at once to a persistent actor under `directive`, and returns the handlers that
/// ran, each with the event that it got.
fn handled(directive: Directive, commands: &[&[Step]]) -> Vec<String> {
  let mut system = build_system(MemJournal::default());
  let (log, child) = (Log::default(), Arc::default());
  let (log_c, child_c) = (Arc::clone(&log), Arc::clone(&child));
  system.actor_of(Props::new(move || Supervisor { log: Arc::clone(&log_c), child: Arc::clone(&child_c), directive }));
  system.run_until_idle();
  let actor = child.lock().expect("child").clone().expect("a started child");
  for command in commands {
    actor.tell(command.to_vec(), actor.no_sender());
  }
  system.run_until_idle();
  let handled = log.lock().expect("log").clone();
  handled
}

#[test]
fn a_resumed_actor_completes_the_persist_whose_handler_panics() {
  let commands: [&[Step]; 3] = [&[Step::Persist("boom")], &[Step::Persist("second")], &[Step::Persist("third")]];
  assert_eq!(handled(Directive::Resume, &commands), ["boom<-boom", "second<-second", "third<-third"]);
}

#[test]
fn a_resumed_actor_completes_the_persist_async_whose_handler_panics() {
  let commands: [&[Step]; 3] =
    [&[Step::PersistAsync("boom")], &[Step::PersistAsync("second")], &[Step::Persist("third")]];
  assert_eq!(handled(Directive::Resume, &commands), ["boom<-boom", "second<-second", "third<-third"]);
}

#[test]
fn a_resumed_actor_completes_the_deferred_handlers_that_panic() {
  let commands: [&[Step]; 3] = [
    &[Step::PersistAsync("first"), Step::Defer("boom"), Step::Persist("second")],
    &[Step::PersistAsync("third"), Step::DeferAsync("boom async"), Step::PersistAsync("fourth")],
    &[Step::Persist("fifth")],
  ];
  assert_eq!(
    handled(Directive::Resume, &commands),
    [
      "first<-first",
      "boom<-boom",
      "second<-second",
      "third<-third",
      "boom async<-boom async",
      "fourth<-fourth",
      "fifth<-fifth",
    ]
  );
}

#[test]
fn a_resumed_actor_writes_what_the_panicking_handler_persisted() {
  let commands: [&[Step]; 2] = [&[Step::PersistThenNest("boom")], &[Step::Persist("second")]];
  assert_eq!(handled(Directive::Resume, &commands), ["boom<-boom", "nested<-nested", "second<-second"]);
}

#[test]
fn a_resumed_actor_writes_what_the_panicking_command_persisted() {
  // No other command follows, which would write the event as well.
  assert_eq!(handled(Directive::Resume, &[&[Step::Persist("first"), Step::Panic]]), ["first<-first"]);
}

#[test]
fn a_restarted_actor_handles_the_commands_after_a_panicking_handler() {
  let commands: [&[Step]; 3] = [&[Step::Persist("boom")], &[Step::Persist("second")], &[Step::Persist("third")]];
  assert_eq!(handled(Directive::Restart, &commands), ["boom<-boom", "second<-second", "third<-third"]);
}
