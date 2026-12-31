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

//! An actor on the threads of its runtime that handles messages whose `Drop` panics (#3907).

use std::any::Any;
use std::fmt;
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

use fraktor_actor::adaptor::StdRuntimeSetup;
use fraktor_actor_kernel::kernel::actor::actor_path::ActorPath;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_selection::{ActorSelectionMessage, SelectionPathElement};
use fraktor_actor_kernel::kernel::actor::actor_system::{configuration::FatalErrorSettings, ActorSystem};
use fraktor_actor_kernel::kernel::actor::dead_letter::{DeadLetterLogLimit, DeadLetterSettings};
use fraktor_actor_kernel::kernel::actor::logging::{EventSink, LogEvent, LogLevel};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::{
  ActorError, Directive, GuardianSupervisorStrategy, SupervisorStrategy,
};
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Identify, Props};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use serde::Deserialize;

/// How long the test waits for the system.
const LIMIT: Duration = Duration::from_secs(10);

/// What the actor does with a value, or who holds the last reference to it.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(tag = "tag")]
pub(crate) enum Place {
  /// A message of `tell`, which `receive` handles.
  Told,
  /// The same message inside the envelope of a selection that ends at the actor.
  Selected,
  /// The message whose handling failed.
  Failed,
}

/// How `receive` fails.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(tag = "tag")]
pub(crate) enum Failing {
  Returned,
  Panicked,
}

#[derive(Default)]
struct Journal {
  entries: Mutex<Vec<String>>,
  changed: Condvar,
}

impl Journal {
  fn note(&self, entry: String) {
    self.entries.lock().expect("no panic holds the journal").push(entry);
    self.changed.notify_all();
  }

  fn count(&self, entry: &str) -> usize {
    self.entries.lock().expect("no panic holds the journal").iter().filter(|noted| *noted == entry).count()
  }

  fn wait_for(&self, entry: &str, times: usize) {
    let entries = self.entries.lock().expect("no panic holds the journal");
    let limit = TestTimeFactor::from_env().dilated(LIMIT);
    let is_missing = |entries: &mut Vec<String>| entries.iter().filter(|noted| *noted == entry).count() < times;
    let (entries, waited) = self.changed.wait_timeout_while(entries, limit, is_missing).expect("wait for the system");
    assert!(!waited.timed_out(), "`{entry}` did not happen {times} times; the system did {entries:?}");
  }
}

/// Notes each `Error` that tells of a dropped value, with the path of its source and without it.
impl EventSink for Journal {
  fn publish(&self, event: &dyn LogEvent) {
    let text = event.message().unwrap_or_default();
    if event.level() == LogLevel::Error && text.starts_with("the drop of ") {
      self.note(text.to_string());
      self.note(format!("{}: {text}", event.log_source()));
    }
  }

  fn as_any(&self) -> &(dyn Any + Send + Sync) {
    self
  }
}

/// A value of the user. Its drop panics, whoever drops it.
struct Frail {
  name: String,
  journal: Arc<Journal>,
}

impl Drop for Frail {
  fn drop(&mut self) {
    self.journal.note(format!("dropped {}", self.name));
    panic!("{}", drop_panic(&self.name));
  }
}

impl fmt::Debug for Frail {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(f, "a value of {}", self.name)
  }
}

impl fmt::Display for Frail {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    fmt::Debug::fmt(self, f)
  }
}

fn drop_panic(name: &str) -> String {
  format!("the drop of {name} panics (expected)")
}

/// Fails the actor that gets it.
struct Fail(Failing, #[expect(dead_code, reason = "the message only has to hold it")] Option<Frail>);
/// Fails the actor that gets it with the value, which may ask for its end before.
struct FailWith(Mutex<Option<Frail>>, Then);
/// Starts a timer whose message is a selection with a uid that is no number.
struct SelectNobody(Mutex<Option<Frail>>);
struct Ping;

/// What becomes of an actor that fails.
#[derive(Clone, Copy, Eq, PartialEq)]
enum Then {
  GoOn,
  /// The actor has asked for its end, and for an answer to its sender behind it.
  Stop,
}

fn take(value: &Mutex<Option<Frail>>) -> Frail {
  value.lock().expect("one reader").take().expect("one message")
}

fn selection_of(value: Frail, elements: Vec<SelectionPathElement>) -> ActorSelectionMessage {
  ActorSelectionMessage::new(Message::new(value), elements, false)
}

/// The actor that handles the messages. Its child fails when it is told to.
struct Target {
  journal: Arc<Journal>,
  is_child: bool,
}

impl Actor for Target {
  fn supervisor_strategy(&self) -> SupervisorStrategy {
    let journal = Arc::clone(&self.journal);
    resuming(move || journal.note(String::from("child decided")))
  }

  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    if !self.is_child {
      let journal = Arc::clone(&self.journal);
      let props = Props::new(move || Self { journal: Arc::clone(&journal), is_child: true });
      context.actor_of(props, "child").expect("a free name");
      self.journal.note(String::from("started"));
    }
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(FailWith(value, then)) = message.downcast_ref::<FailWith>() {
      if *then == Then::Stop {
        context.stop_and_reply_after_termination(context.sender(), Ping);
      }
      return Err(ActorError::custom(take(value)));
    }
    if let Some(SelectNobody(value)) = message.downcast_ref::<SelectNobody>() {
      let selection = selection_of(take(value), vec![SelectionPathElement::parse("child#uid")]);
      return Ok(context.timers().start_single_timer("selection", Message::new(selection), Duration::ZERO)?);
    }
    match message.downcast_ref::<Fail>() {
      | Some(Fail(Failing::Returned, _)) => Err(ActorError::message("the handling fails (expected)")),
      | Some(Fail(Failing::Panicked, _)) => panic!("the handling panics (expected)"),
      | None => {
        self.journal.note(String::from(if message.is::<Ping>() { "answered" } else { "handled" }));
        Ok(())
      },
    }
  }
}

/// Resumes every child that fails, and calls `decided` each time.
fn resuming(decided: impl Fn() + Send + Sync + 'static) -> SupervisorStrategy {
  SupervisorStrategy::one_for_one(3)
    .with_decider(move |_, _| {
      decided();
      Directive::Resume
    })
    .with_logging_enabled(false)
}

/// The supervisor of the target.
struct Parent(Arc<Journal>);

impl Actor for Parent {
  fn supervisor_strategy(&self) -> SupervisorStrategy {
    let journal = Arc::clone(&self.0);
    resuming(move || journal.note(String::from("decided")))
  }

  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let journal = Arc::clone(&self.0);
    let props = Props::new(move || Target { journal: Arc::clone(&journal), is_child: false });
    context.actor_of(props, "target").expect("a free name");
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    self.0.note(String::from("parent answered"));
    Ok(())
  }
}

/// A system with the target, its parent and its child.
pub(crate) struct Handling {
  system: ActorSystem,
  parent: ActorRef,
  target: ActorRef,
  child: ActorRef,
  journal: Arc<Journal>,
}

impl Handling {
  /// Starts the actors. `fatal_errors` tells whether a panic that nobody catches ends the process.
  /// No listener keeps a dead letter, and `/user` resumes who fails too.
  pub(crate) fn start(fatal_errors: FatalErrorSettings) -> Self {
    let setup = ActorSystemSetup::empty()
      .with_setup(StdRuntimeSetup)
      .with_setup(fatal_errors)
      .with_setup(DeadLetterSettings::new(DeadLetterLogLimit::Off, None))
      .with_setup(GuardianSupervisorStrategy::new(|| resuming(|| ())));
    let mut system = ActorSystem::create_with_setup("HandledMessages", setup).expect("the system starts");
    let journal = Arc::new(Journal::default());
    system.set_event_sink(Arc::clone(&journal) as Arc<dyn EventSink>);
    let parent = {
      let journal = Arc::clone(&journal);
      system.actor_of_named(Props::new(move || Parent(Arc::clone(&journal))), "parent").expect("a free name")
    };
    journal.wait_for("started", 1);
    let resolve = |path: String| system.resolve_actor_ref(&ActorPath::from_string(&path).expect("a valid path"));
    let target = resolve(format!("{}/target", parent.path()));
    let child = resolve(format!("{}/child", target.path()));
    Self { system, parent, target, child, journal }
  }

  fn value(&self, name: impl fmt::Debug) -> Frail {
    Frail { name: format!("{name:?}"), journal: Arc::clone(&self.journal) }
  }

  /// Sends the target a value that it handles, and waits until the value is gone.
  pub(crate) fn handle(&self, place: Place) {
    let (value, nobody) = (self.value(place), self.target.no_sender());
    let gone = self.errors(place) + 1;
    match place {
      | Place::Told => self.target.tell(value, nobody),
      | Place::Selected => {
        self.target.tell(selection_of(value, Vec::new()), nobody);
      },
      | Place::Failed => panic!("the target does not handle a message that fails it"),
    }
    self.wait_for_errors(place, gone);
  }

  /// Asks the target for its identity with a value as the identifier.
  pub(crate) fn identify(&self) {
    self.target.tell(Identify::new(self.value("Identify")), self.target.no_sender());
    self.journal.wait_for(&self.error_of("\"Identify\""), 1);
  }

  /// Fails the target with a message that holds a value, and waits for the decision to resume it.
  pub(crate) fn fail(&self, failing: Failing) {
    let decided = self.decisions() + 1;
    self.target.tell(Fail(failing, Some(self.value(Place::Failed))), self.target.no_sender());
    self.journal.wait_for("decided", decided);
  }

  /// Fails the child of the target, which then keeps that failure in the place of its own message.
  pub(crate) fn fail_child(&self) {
    let decided = self.child_decisions() + 1;
    self.child.tell(Fail(Failing::Returned, None), self.child.no_sender());
    self.journal.wait_for("child decided", decided);
  }

  /// Fails the target with an error that is a value, and lets the parent go on, which has kept it.
  pub(crate) fn fail_with_error(&self) {
    self.target.tell(FailWith(self.error(), Then::GoOn), self.target.no_sender());
    self.journal.wait_for("decided", 1);
    self.ping();
    self.parent.tell(Ping, self.parent.no_sender());
    self.journal.wait_for(&drop_panic("\"Error\""), 1);
  }

  /// Fails the target with an error that is a value behind its own stop, so that nobody decides.
  pub(crate) fn fail_with_error_behind_the_stop(&self) {
    self.target.tell(FailWith(self.error(), Then::Stop), self.parent.clone());
    self.journal.wait_for("parent answered", 1);
    self.journal.wait_for(&self.error_of("\"Error\""), 1);
  }

  /// Fails a child of `/user` with an error that is a value, `times` times. Either of the two may
  /// hold the last reference to it.
  pub(crate) fn fail_under_the_guardian(&mut self, times: usize) {
    let journal = Arc::clone(&self.journal);
    let actor = self.system.actor_of(Props::new(move || Target { journal: Arc::clone(&journal), is_child: true }));
    for time in 1..=times {
      actor.tell(FailWith(self.error(), Then::GoOn), actor.no_sender());
      self.journal.wait_for(&drop_panic("\"Error\""), time);
    }
    actor.tell(Ping, actor.no_sender());
    self.journal.wait_for("answered", 1);
  }

  fn error(&self) -> Mutex<Option<Frail>> {
    Mutex::new(Some(self.value("Error")))
  }

  /// Lets a timer send the target a selection that fails it. The timer's own message becomes the
  /// current one, so nobody keeps the value.
  pub(crate) fn fail_with_a_selection_of_a_timer(&self) {
    self.target.tell(SelectNobody(Mutex::new(Some(self.value("Timer")))), self.target.no_sender());
    self.journal.wait_for("decided", 1);
    self.journal.wait_for(&self.error_of("\"Timer\""), 1);
  }

  /// Sends the target a message whose drop does nothing, and waits until it is handled.
  pub(crate) fn ping(&self) {
    let answered = self.answers() + 1;
    self.target.tell(Ping, self.target.no_sender());
    self.journal.wait_for("answered", answered);
  }

  /// Waits until the target has told of `times` drops of a value of `place`.
  pub(crate) fn wait_for_errors(&self, place: Place, times: usize) {
    self.journal.wait_for(&self.error_of(&format!("{place:?}")), times);
  }

  fn error_of(&self, name: &str) -> String {
    format!("{}: {}", self.target.path(), drop_panic(name))
  }

  /// Returns how many values of `place` are gone.
  pub(crate) fn dropped(&self, place: Place) -> usize {
    self.journal.count(&format!("dropped {place:?}"))
  }

  /// Returns how many `Error`s of the target tell of the drop of a value of `place`.
  pub(crate) fn errors(&self, place: Place) -> usize {
    self.journal.count(&self.error_of(&format!("{place:?}")))
  }

  /// Returns how many messages with a value the target has handled.
  pub(crate) fn handled(&self) -> usize {
    self.journal.count("handled")
  }

  /// Returns how many messages without a value the target has handled.
  pub(crate) fn answers(&self) -> usize {
    self.journal.count("answered")
  }

  /// Returns how often the parent was asked about a failure of the target.
  pub(crate) fn decisions(&self) -> usize {
    self.journal.count("decided")
  }

  /// Returns how often the target was asked about a failure of its child.
  pub(crate) fn child_decisions(&self) -> usize {
    self.journal.count("child decided")
  }

  /// Returns how many instances of the target have started.
  pub(crate) fn instances(&self) -> usize {
    self.journal.count("started")
  }

  /// Returns whether the other actors of the system still run.
  pub(crate) fn others_run(&self) -> bool {
    let answers = self.journal.count("parent answered");
    self.parent.tell(Ping, self.parent.no_sender());
    self.journal.wait_for("parent answered", answers + 1);
    !self.system.is_terminated()
  }
}
