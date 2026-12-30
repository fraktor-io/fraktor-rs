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

use super::{context_operations_test::BreakingJournal, *};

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
  props: Props,
  child: Arc<Mutex<Option<ActorRef>>>,
  directive: Directive,
}

impl Actor for Supervisor {
  fn pre_start(&mut self, ctx: &mut ActorContext<'_>) -> Result<(), ActorError> {
    *self.child.lock().expect("child") = Some(ctx.actor_of(self.props.clone(), "persistent").expect("child"));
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

/// Starts a persistent actor of `props` under `directive`.
fn supervised(system: &mut ActorSystem, directive: Directive, props: Props) -> ActorRef {
  let child = Arc::default();
  let child_c = Arc::clone(&child);
  system.actor_of(Props::new(move || Supervisor { props: props.clone(), child: Arc::clone(&child_c), directive }));
  system.run_until_idle();
  let started: Option<ActorRef> = child.lock().expect("child").clone();
  started.expect("a started child")
}

/// Sends `commands` at once to a [`PanickingActor`] under `directive`, and returns the handlers that
/// ran, each with the event that it got.
fn handled(directive: Directive, commands: &[&[Step]]) -> Vec<String> {
  let mut system = build_system(MemJournal::default());
  let log = Log::default();
  let log_c = Arc::clone(&log);
  let props = EventsourcedActor::props(move || PanickingActor(Arc::clone(&log_c)));
  let actor = supervised(&mut system, directive, props);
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

/// A callback of recovery, or of a failed write, in which [`FailingActor`] panics.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Callback {
  ReplayedEvent,
  RecoveryFailure,
  PersistFailure,
}

struct FailingActor {
  log: Log,
  panics_in: Callback,
}

impl FailingActor {
  fn called(&self, callback: Callback, entry: &str) {
    self.log.lock().expect("log").push(entry.to_string());
    if self.panics_in == callback {
      panic_any(Boom);
    }
  }
}

impl PersistentActorBehavior for FailingActor {
  fn persistence_id(&self) -> &str {
    "failing"
  }

  fn receive_recover(&mut self, _: &mut RecoveryContext<'_, '_, Self>, event: RecoveryEvent) -> Result<(), ActorError> {
    if matches!(event, RecoveryEvent::Event(_)) {
      self.called(Callback::ReplayedEvent, "replayed event");
      return Err(IllegalStateError::new("not replayed".into()).into());
    }
    Ok(())
  }

  fn receive_command(&mut self, ctx: &mut CommandContext<'_, '_, Self>, message: Message) -> Result<(), ActorError> {
    ctx.persist(message, |_, _, _| Ok(()))
  }

  fn on_recovery_failure(&mut self, _: &mut RecoveryContext<'_, '_, Self>, _: &ActorError, _: Option<&Message>) {
    self.called(Callback::RecoveryFailure, "recovery failure");
  }

  fn on_persist_failure(&mut self, _: &mut CommandContext<'_, '_, Self>, _: &ActorError, _: &Message, _: u64) {
    self.called(Callback::PersistFailure, "persist failure");
  }

  fn post_stop(&mut self, _: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.log.lock().expect("log").push("stopped".to_string());
    Ok(())
  }
}

/// Stores one event, and then runs a [`FailingActor`] that panics in `callback` under a supervisor
/// that resumes it. Returns the callbacks that ran.
fn failed(callback: Callback) -> Vec<String> {
  let journal = BreakingJournal::default();
  let mut system = build_system(journal.clone());
  let log = Log::default();
  let props = || {
    let log = Arc::clone(&log);
    EventsourcedActor::props(move || FailingActor { log: Arc::clone(&log), panics_in: callback })
  };
  let writer = supervised(&mut system, Directive::Resume, props());
  if callback == Callback::PersistFailure {
    journal.broken.store(true, Ordering::SeqCst);
  }
  writer.tell("event".to_string(), writer.no_sender());
  system.run_until_idle();
  if callback != Callback::PersistFailure {
    supervised(&mut system, Directive::Resume, props());
  }
  let called = log.lock().expect("log").clone();
  called
}

/// `Eventsourced.scala:776-784`
#[test]
fn a_panic_in_the_replay_of_an_event_fails_the_recovery() {
  assert_eq!(failed(Callback::ReplayedEvent), ["replayed event", "recovery failure", "stopped"]);
}

/// `Eventsourced.scala:781-782`
#[test]
fn an_actor_stops_when_its_recovery_failure_hook_panics() {
  assert_eq!(failed(Callback::RecoveryFailure), ["replayed event", "recovery failure", "stopped"]);
}

/// `Eventsourced.scala:905-907`
#[test]
fn an_actor_stops_when_its_persist_failure_hook_panics() {
  assert_eq!(failed(Callback::PersistFailure), ["persist failure", "stopped"]);
}
