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

//! Actors on the threads of their runtime that are done with values whose `Drop` panics (#3907).

use std::any::Any;
use std::fmt;
use std::iter;
use std::panic::panic_any;
use std::sync::mpsc::{channel, Sender};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

use fraktor_actor::adaptor::StdRuntimeSetup;
use fraktor_actor_kernel::kernel::actor::actor_path::ActorPath;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_selection::{ActorSelectionMessage, SelectionPathElement};
use fraktor_actor_kernel::kernel::actor::actor_system::{configuration::FatalErrorSettings, ActorSystem};
use fraktor_actor_kernel::kernel::actor::dead_letter::{DeadLetter, DeadLetterLogLimit, DeadLetterSettings};
use fraktor_actor_kernel::kernel::actor::logging::{Error, EventSink, LogEvent, LogLevel, LoggerSpec, LoggersSetup};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::{
  ActorError, Directive, FailureCause, GuardianSupervisorStrategy, SupervisorStrategy,
};
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Identify, PoisonPill, Props};
use fraktor_actor_kernel::kernel::dispatch::{Dispatchers, Failure, RestartCause, SystemMessage};
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_port::executor::{ExecutorKind, ExecutorSettings, FixedPoolSize};
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use serde::Deserialize;

/// How long the test waits for the system.
const LIMIT: Duration = Duration::from_secs(10);
/// A dispatcher with a single thread, which the gate can hold.
const ONE_THREAD: &str = "one-thread";

/// A message with a value that the target handles.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(tag = "tag")]
pub(crate) enum Kind {
  /// A message of `tell`.
  Told,
  /// The same message inside the envelope of a selection that ends at the target.
  Selected,
  /// The identifier of an `Identify`.
  Identified,
  /// The cause of an error that comes by `tell`. The error itself drops without a panic.
  Caused,
}

/// How `receive` fails.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(tag = "tag")]
pub(crate) enum Failing {
  Returned,
  Panicked,
}

/// The actor that holds the error of a failed child last.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(tag = "tag")]
pub(crate) enum Holder {
  /// The child, which its parent has resumed.
  ResumedChild,
  /// The child, which its parent has resumed before it had an instance.
  UncreatedChild,
  /// The child, which has asked for its stop, so that nobody decides.
  LeavingChild,
  /// `/user`, which has stopped the child.
  DecidingGuardian,
  /// `/user`, which no longer knows the child.
  UnawareGuardian,
}

/// The actor that an `Error` names.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
pub(crate) enum Source {
  Nobody,
  Target,
  Child,
  Guardian,
  /// The supervisor of the target.
  Parent,
  /// A supervisor that ends an incarnation while it keeps the errors of its child.
  Keeper,
  /// A subscriber of the event stream.
  Listener,
}

/// The supervisor of a child whose restarts fail, and which it stops in the end.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(tag = "tag")]
pub(crate) enum Supervisor {
  /// `/user`, which drops the errors once it has stopped the child.
  StoppingGuardian,
  /// The parent of the target, which keeps the errors until its next message.
  StoppingParent,
}

/// What makes an actor let go of an error that was raised around another one.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(tag = "tag")]
pub(crate) enum Cleanup {
  /// `/user` has stopped the child.
  GuardianDecides,
  /// `/user` has stopped the child, whose restart failed with one more such error.
  RestartFails,
  /// The supervisor stops while it keeps the failure.
  KeeperStops,
  /// The supervisor restarts while it keeps the failure.
  KeeperRestarts,
  /// The child has restarted, and its parent has forgotten the failure.
  ChildRecovers,
}

/// The hook that returns an error on which nobody decides.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(tag = "tag")]
pub(crate) enum Hook {
  PreRestart,
  PostStop,
}

/// What an error holds.
/// The system message that takes an error with its cause into a dead letter.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(tag = "tag")]
pub(crate) enum Letter {
  #[serde(rename = "FailedLetter")]
  Failed,
  #[serde(rename = "RecreateLetter")]
  Recreate,
  #[serde(rename = "ResumeLetter")]
  Resume,
}

impl Letter {
  /// Returns the message for the failure of `child` with `error`.
  fn with(self, child: &ActorRef, error: ActorError) -> SystemMessage {
    match self {
      | Self::Failed => SystemMessage::failed(Box::new(Failure::new(child.clone(), error))),
      | Self::Recreate => SystemMessage::Recreate { cause: RestartCause::new(error) },
      | Self::Resume => SystemMessage::Resume { cause: Some(RestartCause::new(error)) },
    }
  }
}

#[derive(Clone, Copy)]
enum Nesting {
  /// A value.
  Single,
  /// A value, and a cause with one more.
  Nested,
  /// A text, and a cause with a value.
  CauseAlone,
}

/// The errors of a child and of its restarts that fail.
#[derive(Clone, Copy)]
struct Errors {
  name: &'static str,
  restarts: usize,
  nesting: Nesting,
}

impl Errors {
  const fn single(restarts: usize) -> Self {
    Self { name: "Restart", restarts, nesting: Nesting::Single }
  }

  const fn nested(restarts: usize, is_logged: bool) -> Self {
    Self { name: if is_logged { LOGGED } else { "Nested" }, restarts, nesting: Nesting::Nested }
  }

  /// Returns the note of an `Error` that tells of the drop of one of the values.
  fn entry(self) -> String {
    format!("error {:?}", self.name)
  }

  const fn values(self) -> usize {
    match self.nesting {
      | Nesting::Single | Nesting::CauseAlone => self.restarts + 1,
      | Nesting::Nested => 2 * (self.restarts + 1),
    }
  }
}

#[derive(Default)]
struct Journal {
  entries: Mutex<Vec<String>>,
  changed: Condvar,
}

impl Journal {
  fn note(&self, entry: impl Into<String>) {
    self.entries.lock().expect("no panic holds the journal").push(entry.into());
    self.changed.notify_all();
  }

  fn count(&self, entry: &str) -> usize {
    self.count_where(|noted| noted == entry)
  }

  fn count_where(&self, is_counted: impl Fn(&str) -> bool) -> usize {
    self.entries.lock().expect("no panic holds the journal").iter().filter(|noted| is_counted(noted)).count()
  }

  fn last_behind(&self, prefix: &str) -> Option<String> {
    let entries = self.entries.lock().expect("no panic holds the journal");
    entries.iter().rev().find_map(|noted| noted.strip_prefix(prefix)).map(String::from)
  }

  fn wait_for(&self, entry: &str, times: usize) {
    let entries = self.entries.lock().expect("no panic holds the journal");
    let limit = TestTimeFactor::from_env().dilated(LIMIT);
    let is_missing = |entries: &mut Vec<String>| entries.iter().filter(|noted| *noted == entry).count() < times;
    let (entries, waited) = self.changed.wait_timeout_while(entries, limit, is_missing).expect("wait for the system");
    assert!(!waited.timed_out(), "`{entry}` did not happen {times} times; the system did {entries:?}");
  }

  /// Runs `act`, and waits until `entry` is noted once more.
  fn wait_behind(&self, entry: &str, act: impl FnOnce()) {
    let times = self.count(entry) + 1;
    act();
    self.wait_for(entry, times);
  }
}

/// Notes each `Error` that tells of a dropped value: first its source, and then the value. Also
/// notes each one that tells of a failure with a value.
impl EventSink for Journal {
  fn publish(&self, event: &dyn LogEvent) {
    let text = event.message().unwrap_or_default();
    if let Some(name) = text.strip_prefix(DROP_PANIC).filter(|_| event.level() == LogLevel::Error) {
      self.note(format!("source {}", event.log_source()));
      self.note(format!("error {name}"));
    } else if event.level() == LogLevel::Error && text.starts_with(VALUE) {
      self.note("logged");
    }
  }

  fn as_any(&self) -> &(dyn Any + Send + Sync) {
    self
  }
}

/// The start of the name of each leaf below the parent.
const LEAF: &str = "leaf-";
/// The start of the name of each child whose restarts fail.
const FRAGILE: &str = "fragile-";
/// The start of the name of a fragile child that its supervisor restarts once more.
const RECOVERING: &str = "fragile-recovering-";
/// The start of the name of a fragile child whose supervisor fails as it decides on it.
const FATAL: &str = "fragile-fatal-";
/// The start of the name of each supervisor that ends with the errors of its child.
const KEEPER: &str = "keeper-";
/// The start of the note that the last restart of a child has begun. The name of the child follows.
const LAST_RESTART: &str = "last restart of ";
/// The start of the name of each actor whose hook fails.
const HOOKED: &str = "hooked-";
/// The start of the name of each subscriber of the event stream.
const LISTENER: &str = "listener-";
/// The name of the values that a supervisor logs.
const LOGGED: &str = "Logged";
/// The start of the text of a value.
const VALUE: &str = "a value of ";
const DROP_PANIC: &str = "expected panic of the drop of ";

/// A value of the user. Its drop panics, whoever drops it.
struct Frail {
  name: String,
  journal: Arc<Journal>,
}

impl Drop for Frail {
  fn drop(&mut self) {
    self.journal.note(format!("dropped {}", self.name));
    panic!("{DROP_PANIC}{}", self.name);
  }
}

impl fmt::Debug for Frail {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(f, "{VALUE}{}", self.name)
  }
}

impl fmt::Display for Frail {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    fmt::Debug::fmt(self, f)
  }
}

/// A value that one actor takes out of a message.
struct Once<T>(Mutex<Option<T>>);

impl<T> Once<T> {
  fn new(value: T) -> Self {
    Self(Mutex::new(Some(value)))
  }

  fn take(&self) -> T {
    self.0.lock().expect("one reader").take().expect("one message")
  }
}

/// Fails the actor that gets it.
struct Fail(Failing, #[expect(dead_code, reason = "the message only has to hold it")] Option<Frail>);
/// Fails the leaf that gets it with the error.
struct FailWith(Once<ActorError>, Behind);
/// Starts a timer whose message is a selection with a uid that is no number.
struct SelectNobody(Once<Frail>);
/// Starts a leaf under the parent, and hands it over.
struct Spawn(Props, String, Sender<ActorRef>);
/// Holds the thread of the gate until the next release.
struct Hold;
struct Ping;

/// What a leaf has done before it fails.
#[derive(Clone, Copy)]
enum Behind {
  Nothing,
  /// It has closed the gate, so its thread does not come back to it until the release.
  ClosedGate,
  /// It has asked for its end, and for an answer to its sender behind it.
  QueuedStop,
}

fn selection_of(value: Frail, elements: Vec<SelectionPathElement>) -> ActorSelectionMessage {
  ActorSelectionMessage::new(Message::new(value), elements, false)
}

/// Tells whether a supervisor logs a failure with `cause`.
fn is_logged(cause: &FailureCause) -> bool {
  iter::successors(Some(cause), |cause| cause.cause())
    .any(|cause| cause.with_ref(|value: &Frail| value.name.contains(LOGGED)).ok().flatten() == Some(true))
}

/// Takes `directive` for every child that fails, and notes `decided` each time.
///
/// A fragile child is restarted, and stopped once its last restart has failed, unless its name
/// says otherwise. A keeper that failed is restarted, and nobody counts that.
///
/// The decision on a child that has closed the gate waits until the gate holds the thread. The run
/// in which such a child fails handles the system messages that arrive before its end (Pekko's
/// `Mailbox.scala:262-294`). A `Resume` that was sent earlier could be one of them, and the child
/// would drop its error before the gate gets the thread.
fn deciding(directive: Directive, journal: &Arc<Journal>, decided: &'static str) -> SupervisorStrategy {
  let journal = Arc::clone(journal);
  SupervisorStrategy::one_for_one(3)
    .with_decider(move |child, _| {
      let path = child.path();
      if path.name().starts_with(KEEPER) {
        return Directive::Restart;
      }
      let is_fragile = path.name().starts_with(FRAGILE);
      if is_fragile && journal.count(&format!("{LAST_RESTART}{}", path.name())) == 0 {
        return Directive::Restart;
      }
      if is_fragile || path.name().starts_with(LEAF) {
        journal.wait_for("held", journal.count("released") + 1);
      }
      journal.note(decided);
      match path.name() {
        | name if name.starts_with(FATAL) => panic!("the decider panics (expected)"),
        | name if name.starts_with(RECOVERING) || name.starts_with(HOOKED) => Directive::Restart,
        | _ if is_fragile => Directive::Stop,
        | _ => directive,
      }
    })
    .with_log_filter(is_logged)
}

/// The actor that handles the messages. Its child fails when it is told to.
struct Target {
  journal: Arc<Journal>,
  is_child: bool,
}

impl Actor for Target {
  fn supervisor_strategy(&self) -> SupervisorStrategy {
    deciding(Directive::Resume, &self.journal, "child decided")
  }

  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    if !self.is_child {
      let journal = Arc::clone(&self.journal);
      let props = Props::new(move || Self { journal: Arc::clone(&journal), is_child: true });
      context.actor_of(props, "child").expect("a free name");
      self.journal.note("started");
    }
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(SelectNobody(value)) = message.downcast_ref::<SelectNobody>() {
      let selection = selection_of(value.take(), vec![SelectionPathElement::parse("child#uid")]);
      return Ok(context.timers().start_single_timer("selection", Message::new(selection), Duration::ZERO)?);
    }
    match message.downcast_ref::<Fail>() {
      | Some(Fail(Failing::Returned, _)) => Err(ActorError::message("the handling fails (expected)")),
      | Some(Fail(Failing::Panicked, _)) => panic!("the handling panics (expected)"),
      | None => {
        self.journal.note(if message.is::<Ping>() { "answered" } else { "handled" });
        Ok(())
      },
    }
  }
}

/// The supervisor of the target and of the leaves that it resumes.
struct Parent(Arc<Journal>);

impl Actor for Parent {
  fn supervisor_strategy(&self) -> SupervisorStrategy {
    deciding(Directive::Resume, &self.0, "decided")
  }

  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let journal = Arc::clone(&self.0);
    let props = Props::new(move || Target { journal: Arc::clone(&journal), is_child: false });
    context.actor_of(props, "target").expect("a free name");
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(Spawn(props, name, hand_over)) = message.downcast_ref::<Spawn>() {
      let leaf = context.actor_of(props.clone(), name).expect("a free name");
      hand_over.send(leaf).expect("the test waits for the leaf");
    } else {
      self.0.note("parent answered");
    }
    Ok(())
  }
}

/// A supervisor of one fragile child. Nothing but its own end makes it forget the errors.
struct Keeper(Arc<Journal>);

impl Actor for Keeper {
  fn supervisor_strategy(&self) -> SupervisorStrategy {
    deciding(Directive::Stop, &self.0, "decided")
  }

  fn pre_start(&mut self, _context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.0.note("keeper started");
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let Spawn(props, name, hand_over) = message.downcast_ref::<Spawn>().expect("the only message");
    let child = context.actor_of(props.clone(), name).expect("a free name");
    hand_over.send(child).expect("the test waits for the child");
    Ok(())
  }
}

/// A child for one failure with an error that is a value.
struct Leaf {
  journal: Arc<Journal>,
  gate: ActorRef,
  /// The error of its first start.
  start_error: Arc<Mutex<Option<ActorError>>>,
}

impl Leaf {
  fn close_gate(&self) {
    self.gate.tell(Hold, self.gate.no_sender());
  }
}

impl Actor for Leaf {
  fn pre_start(&mut self, _context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let error = self.start_error.lock().expect("one reader").take();
    error.map_or(Ok(()), |error| {
      self.close_gate();
      Err(error)
    })
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let Some(FailWith(error, behind)) = message.downcast_ref::<FailWith>() else {
      self.journal.note("leaf answered");
      return Ok(());
    };
    match behind {
      | Behind::Nothing => {},
      | Behind::ClosedGate => self.close_gate(),
      | Behind::QueuedStop => context.stop_and_reply_after_termination(context.sender(), Ping),
    }
    Err(error.take())
  }
}

/// A child that fails, and fails each of its restarts, with an error that is a value. A restart
/// behind them succeeds.
struct Fragile {
  journal: Arc<Journal>,
  gate: ActorRef,
  /// One error for each restart that fails.
  errors: Arc<Mutex<Vec<ActorError>>>,
}

impl Fragile {
  /// Closes the gate in the run of the last failure, so that the supervisor decides behind it.
  fn note_last_failure(&self, context: &ActorContext<'_>) {
    self.journal.note(format!("{LAST_RESTART}{}", context.self_ref().path().name()));
    self.gate.tell(Hold, self.gate.no_sender());
  }
}

impl Actor for Fragile {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let Some(FailWith(error, _)) = message.downcast_ref::<FailWith>() else {
      self.journal.note("leaf answered");
      return Ok(());
    };
    if self.errors.lock().expect("one reader").is_empty() {
      self.note_last_failure(context);
    }
    Err(error.take())
  }

  fn post_restart(&mut self, context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
    let mut errors = self.errors.lock().expect("one reader");
    let Some(error) = errors.pop() else { return Ok(()) };
    if errors.is_empty() {
      self.note_last_failure(context);
    }
    Err(error)
  }
}

/// An actor whose last hook, or the one before its restart, returns an error.
struct Hooked {
  journal: Arc<Journal>,
  hook: Hook,
  error: Arc<Once<ActorError>>,
}

impl Actor for Hooked {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<Ping>() {
      self.journal.note("leaf answered");
      return Ok(());
    }
    Err(ActorError::message("the handling fails (expected)"))
  }

  fn pre_restart(
    &mut self,
    _context: &mut ActorContext<'_>,
    _reason: &FailureCause,
    _message: Option<&Message>,
  ) -> Result<(), ActorError> {
    if self.hook == Hook::PreRestart {
      Err(self.error.take())
    } else {
      Ok(())
    }
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    if self.hook == Hook::PostStop {
      Err(self.error.take())
    } else {
      Ok(())
    }
  }
}

/// Holds each event that tells of a value until everybody else has let go of it. It answers a `Ping`
/// behind the drop of the event.
struct Listener(Arc<Journal>);

impl Actor for Listener {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<Ping>() {
      self.0.note("listener answered");
    }
    let text = message.downcast_ref::<Error>().and_then(|event| event.message());
    let letter = message.downcast_ref::<DeadLetter>().map(DeadLetter::message);
    if text.is_some_and(|text| text.starts_with(VALUE)) || letter.is_some_and(Message::is::<SystemMessage>) {
      let times = self.0.count("forgotten") + 1;
      self.0.note("heard");
      self.0.wait_for("forgotten", times);
    }
    Ok(())
  }
}

/// Holds the thread that it shares with the leaves from each `Hold` to the release of it.
struct Gate {
  journal: Arc<Journal>,
  holds: usize,
}

impl Actor for Gate {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    self.holds += 1;
    self.journal.note("held");
    self.journal.wait_for("released", self.holds);
    Ok(())
  }
}

/// A system with the target, its parent and its child.
pub(crate) struct Handling {
  system: ActorSystem,
  parent: ActorRef,
  target: ActorRef,
  child: ActorRef,
  gate: ActorRef,
  leaves: usize,
  journal: Arc<Journal>,
}

impl Handling {
  /// Starts the actors. `fatal_errors` tells whether a panic that nobody catches ends the process.
  /// No listener keeps a dead letter, no logger keeps an event, and `/user` stops who fails.
  pub(crate) fn start(fatal_errors: FatalErrorSettings) -> Self {
    let journal = Arc::new(Journal::default());
    let guardian = Arc::clone(&journal);
    let one_thread =
      ExecutorSettings::empty().with_executor(ExecutorKind::ThreadPool).with_fixed_pool_size(FixedPoolSize::Threads(1));
    let setup = ActorSystemSetup::empty()
      .with_setup(StdRuntimeSetup)
      .with_setup(Dispatchers::with_defaults().with_executor_settings(ONE_THREAD, one_thread))
      .with_setup(fatal_errors)
      .with_setup(DeadLetterSettings::new(DeadLetterLogLimit::Off, None))
      .with_setup(LoggersSetup::defaults().with_loggers(vec![LoggerSpec::standard_out_logger()]))
      .with_setup(GuardianSupervisorStrategy::new(move || deciding(Directive::Stop, &guardian, "decided")));
    let mut system = ActorSystem::create_with_setup("HandledMessages", setup).expect("the system starts");
    system.set_event_sink(Arc::clone(&journal) as Arc<dyn EventSink>);
    let gate = {
      let journal = Arc::clone(&journal);
      system.actor_of(Props::new(move || Gate { journal: Arc::clone(&journal), holds: 0 }).with_dispatcher(ONE_THREAD))
    };
    let parent = {
      let journal = Arc::clone(&journal);
      system.actor_of_named(Props::new(move || Parent(Arc::clone(&journal))), "parent").expect("a free name")
    };
    journal.wait_for("started", 1);
    let resolve = |path: String| system.resolve_actor_ref(&ActorPath::from_string(&path).expect("a valid path"));
    let target = resolve(format!("{}/target", parent.path()));
    let child = resolve(format!("{}/child", target.path()));
    Self { system, parent, target, child, gate, leaves: 0, journal }
  }

  fn value(&self, name: impl fmt::Debug) -> Frail {
    Frail { name: format!("{name:?}"), journal: Arc::clone(&self.journal) }
  }

  /// Returns an error with the values of `name` that `nesting` calls for.
  fn error(&self, name: impl fmt::Debug, nesting: Nesting) -> ActorError {
    let error = ActorError::custom(self.value(&name));
    match nesting {
      | Nesting::Single => error,
      | Nesting::Nested => ActorError::custom(self.value(&name)).with_cause(error),
      | Nesting::CauseAlone => ActorError::message(format!("{VALUE}{name:?}")).with_cause(error),
    }
  }

  /// Runs `act`, and waits until an `Error` tells of the drop of one more value of `name`.
  fn wait_for_drop(&self, name: impl fmt::Debug, act: impl FnOnce()) {
    self.journal.wait_behind(&format!("error {name:?}"), act);
  }

  /// Sends the target a value that it handles, and waits until the value is gone.
  pub(crate) fn handle(&self, kind: Kind) {
    let (value, nobody) = (self.value(kind), self.target.no_sender());
    self.wait_for_drop(kind, || match kind {
      | Kind::Told => self.target.tell(value, nobody),
      | Kind::Selected => self.target.tell(selection_of(value, Vec::new()), nobody),
      | Kind::Identified => self.target.tell(Identify::new(value), nobody),
      | Kind::Caused => self.target.tell(ActorError::message("an error").with_cause(ActorError::custom(value)), nobody),
    });
  }

  /// Fails the target with a message that holds a value, and waits for the decision to resume it.
  pub(crate) fn fail(&self, failing: Failing) {
    let message = Fail(failing, Some(self.value("Failed")));
    self.journal.wait_behind("decided", || self.target.tell(message, self.target.no_sender()));
  }

  /// Lets a timer send the target a selection that fails it. The timer's own message becomes the
  /// current one, so nobody keeps the value.
  pub(crate) fn fail_by_timer(&self) {
    let message = SelectNobody(Once::new(self.value("Timer")));
    self.wait_for_drop("Timer", || {
      self.journal.wait_behind("decided", || self.target.tell(message, self.target.no_sender()));
    });
  }

  /// Fails the child of the target, which then keeps that failure in the place of its own message.
  pub(crate) fn fail_child(&self) {
    let message = Fail(Failing::Returned, None);
    self.journal.wait_behind("child decided", || self.child.tell(message, self.child.no_sender()));
  }

  /// Fails a new child with an error that is a value, and waits until `holder` has dropped it.
  pub(crate) fn end_error(&mut self, holder: Holder) {
    let error = self.error(holder, Nesting::Single);
    match holder {
      | Holder::ResumedChild => {
        let leaf = self.leaf_below_parent(None);
        let message = FailWith(Once::new(error), Behind::ClosedGate);
        self.journal.wait_behind("decided", || leaf.tell(message, leaf.no_sender()));
        self.drop_behind_the_gate(holder, &leaf);
      },
      | Holder::UncreatedChild => {
        let decided = self.decisions() + 1;
        let leaf = self.leaf_below_parent(Some(error));
        self.journal.wait_for("decided", decided);
        self.drop_behind_the_gate(holder, &leaf);
      },
      | Holder::LeavingChild => {
        let leaf = self.leaf_below_parent(None);
        let message = FailWith(Once::new(error), Behind::QueuedStop);
        self.wait_for_drop(holder, || {
          self.journal.wait_behind("parent answered", || leaf.tell(message, self.parent.clone()));
        });
      },
      | Holder::DecidingGuardian => {
        let leaf = self.leaf_below_guardian();
        let message = FailWith(Once::new(error), Behind::Nothing);
        self.wait_for_drop(holder, || {
          self.journal.wait_behind("decided", || leaf.tell(message, leaf.no_sender()));
        });
      },
      | Holder::UnawareGuardian => {
        let leaf = self.leaf_below_guardian();
        let error = Once::new(error);
        let watcher =
          self.system.function_ref(&format!("watcher-{}", self.leaves), move |_, _| panic_any(error.take()));
        self.system.watch(&watcher, &leaf);
        self.wait_for_drop(holder, || leaf.tell(PoisonPill, leaf.no_sender()));
      },
    }
  }

  /// Fails a child of `supervisor` and then each of its `restarts`, and waits until the supervisor
  /// has dropped all of these errors. The gate holds the thread of the child, so nobody else has
  /// one of them.
  pub(crate) fn fail_restarts(&mut self, supervisor: Supervisor, restarts: usize) {
    self.fail_restarts_with(supervisor, Errors::single(restarts));
  }

  fn fail_restarts_with(&mut self, supervisor: Supervisor, errors: Errors) {
    let (props, name) = self.fragile(FRAGILE, errors);
    let child = match supervisor {
      | Supervisor::StoppingGuardian => self.system.actor_of_named(props, &name).expect("a free name"),
      | Supervisor::StoppingParent => self.child_of_parent(props, name),
    };
    self.wait_for_drops(errors, || {
      self.fail_fragile(&child, errors);
      if matches!(supervisor, Supervisor::StoppingParent) {
        self.ping_parent();
      }
    });
    self.journal.note("released");
  }

  /// Fails a child of a new supervisor and then each of its `restarts`. The supervisor stops the
  /// child, and gets its own stop before any other message. It drops these errors as it ends.
  pub(crate) fn stop_keeper(&mut self, restarts: usize) {
    self.stop_keeper_with(Errors::single(restarts));
  }

  fn stop_keeper_with(&mut self, errors: Errors) {
    let (props, name) = self.fragile(FRAGILE, errors);
    let keeper = self.keeper();
    let child = Self::child_of(&keeper, props, name);
    self.fail_fragile(&child, errors);
    let told = self.told_behind(errors);
    self.system.stop(&keeper);
    self.journal.note("released");
    self.wait_until_told(errors, told);
  }

  /// Fails a child of a new supervisor and then each of its `restarts`. The supervisor fails as it
  /// decides on the last one, and drops these errors with the incarnation that the guardian ends.
  pub(crate) fn restart_keeper(&mut self, restarts: usize) {
    self.restart_keeper_with(Errors::single(restarts));
  }

  fn restart_keeper_with(&mut self, errors: Errors) {
    let (props, name) = self.fragile(FATAL, errors);
    let keeper = self.keeper();
    let child = Self::child_of(&keeper, props, name);
    self.journal.wait_behind("keeper started", || {
      self.wait_for_drops(errors, || self.fail_fragile(&child, errors));
      // The new incarnation starts once the child has gone.
      self.journal.note("released");
    });
  }

  /// Fails a child of the parent and then each of its `restarts`. The restart behind them succeeds,
  /// and the parent has forgotten the errors by then, so the child drops them.
  pub(crate) fn recover_child(&mut self, restarts: usize) {
    self.recover_child_with(Errors::single(restarts));
  }

  fn recover_child_with(&mut self, errors: Errors) {
    let (props, name) = self.fragile(RECOVERING, errors);
    let child = self.child_of_parent(props, name);
    self.fail_fragile(&child, errors);
    self.ping_parent();
    self.wait_for_drops(errors, || self.journal.note("released"));
    self.journal.wait_behind("leaf answered", || child.tell(Ping, child.no_sender()));
  }

  /// Fails a new child with an error that was raised around another one, and waits until `cleanup`
  /// has dropped both.
  pub(crate) fn end_nested(&mut self, cleanup: Cleanup, is_logged: bool) {
    let errors = Errors::nested(usize::from(cleanup == Cleanup::RestartFails), is_logged);
    match cleanup {
      | Cleanup::GuardianDecides | Cleanup::RestartFails => {
        self.fail_restarts_with(Supervisor::StoppingGuardian, errors);
      },
      | Cleanup::KeeperStops => self.stop_keeper_with(errors),
      | Cleanup::KeeperRestarts => self.restart_keeper_with(errors),
      | Cleanup::ChildRecovers => self.recover_child_with(errors),
    }
  }

  /// Lets a subscriber of the event stream hold the event of such a failure last, and waits until it
  /// has dropped the event. Both errors panic, or the cause alone when `is_cause_alone`.
  pub(crate) fn hear_nested(&mut self, is_cause_alone: bool) {
    let nesting = if is_cause_alone { Nesting::CauseAlone } else { Nesting::Nested };
    let errors = Errors { nesting, ..Errors::nested(0, true) };
    let journal = Arc::clone(&self.journal);
    let listener = Props::new(move || Listener(Arc::clone(&journal)));
    let (props, name) = self.fragile(FRAGILE, errors);
    let listener = self.system.actor_of_named(listener, &format!("{LISTENER}{}", self.leaves)).expect("a free name");
    let stream = self.system.event_stream();
    assert!(stream.subscribe(Some(listener.clone()), EventClass::of::<Error>()), "a new subscriber");
    let child = self.child_of_parent(props, name);
    self.journal.wait_behind("heard", || self.fail_fragile(&child, errors));
    assert!(stream.unsubscribe(Some(listener.clone()), EventClass::of::<Error>()), "a subscriber");
    self.ping_parent();
    let dropped = self.dropped();
    self.journal.note("released");
    self.journal.note("forgotten");
    self.journal.wait_behind("listener answered", || listener.tell(Ping, listener.no_sender()));
    assert_eq!(self.dropped(), dropped + errors.values(), "the event has kept every value");
    self.system.stop(&listener);
  }

  /// Sends `letter` with an error and its cause to an actor that has ended, and waits until the dead
  /// letter is gone. With `has_reader` a subscriber holds it last, and else this thread does.
  pub(crate) fn bury_nested(&mut self, letter: Letter, has_reader: bool) {
    let errors = Errors::nested(0, false);
    self.leaves += 1;
    let ended = self.keeper();
    let journal = Arc::clone(&self.journal);
    let watcher = self.system.function_ref(&format!("mourner-{}", self.leaves), move |_, _| journal.note("ended"));
    self.system.watch(&watcher, &ended);
    self.journal.wait_behind("ended", || self.system.stop(&ended));
    let message = letter.with(&self.child, self.error(errors.name, errors.nesting));
    let bury = || assert!(ended.send_system_message(message).is_ok(), "the message becomes a dead letter");
    let dropped = self.dropped();
    if has_reader {
      let journal = Arc::clone(&self.journal);
      let reader = Props::new(move || Listener(Arc::clone(&journal)));
      let reader = self.system.actor_of_named(reader, &format!("{LISTENER}{}", self.leaves)).expect("a free name");
      let stream = self.system.event_stream();
      assert!(stream.subscribe(Some(reader.clone()), EventClass::of::<DeadLetter>()), "a new subscriber");
      self.journal.wait_behind("heard", bury);
      assert!(stream.unsubscribe(Some(reader.clone()), EventClass::of::<DeadLetter>()), "a subscriber");
      assert_eq!(self.dropped(), dropped, "the dead letter keeps every value");
      self.journal.note("forgotten");
      self.journal.wait_behind("listener answered", || reader.tell(Ping, reader.no_sender()));
      self.system.stop(&reader);
    } else {
      bury();
    }
    assert_eq!(self.dropped(), dropped + errors.values(), "the dead letter has taken every value along");
  }

  /// Ends an incarnation whose `hook` returns an error that was raised around another one.
  pub(crate) fn fail_hook(&mut self, hook: Hook) {
    let errors = Errors::nested(0, true);
    let (journal, error) = (Arc::clone(&self.journal), Arc::new(Once::new(self.error(errors.name, errors.nesting))));
    let props = Props::new(move || Hooked { journal: Arc::clone(&journal), hook, error: Arc::clone(&error) });
    self.leaves += 1;
    let actor = self.child_of_parent(props, format!("{HOOKED}{}", self.leaves));
    let told = self.told_behind(errors);
    match hook {
      | Hook::PreRestart => {
        actor.tell(Fail(Failing::Returned, None), actor.no_sender());
        self.journal.wait_behind("leaf answered", || actor.tell(Ping, actor.no_sender()));
      },
      | Hook::PostStop => self.system.stop(&actor),
    }
    self.wait_until_told(errors, told);
  }

  /// Returns the recipe and the name of a child that fails with `errors`.
  fn fragile(&mut self, kind: &str, errors: Errors) -> (Props, String) {
    let (journal, gate) = (Arc::clone(&self.journal), self.gate.clone());
    let errors = (0..errors.restarts).map(|_| self.error(errors.name, errors.nesting)).collect();
    let errors = Arc::new(Mutex::new(errors));
    let new = move || Fragile { journal: Arc::clone(&journal), gate: gate.clone(), errors: Arc::clone(&errors) };
    self.leaves += 1;
    (Props::new(new).with_dispatcher(ONE_THREAD), format!("{kind}{}", self.leaves))
  }

  fn keeper(&mut self) -> ActorRef {
    let journal = Arc::clone(&self.journal);
    let props = Props::new(move || Keeper(Arc::clone(&journal)));
    self.system.actor_of_named(props, &format!("{KEEPER}{}", self.leaves)).expect("a free name")
  }

  /// Fails `child`, and waits for the decision on the last of its restarts that fails.
  fn fail_fragile(&self, child: &ActorRef, errors: Errors) {
    let message = FailWith(Once::new(self.error(errors.name, errors.nesting)), Behind::Nothing);
    self.journal.wait_behind("decided", || child.tell(message, child.no_sender()));
  }

  /// Runs `act`, and waits until an `Error` has told of the drop of each value in `errors`.
  fn wait_for_drops(&self, errors: Errors, act: impl FnOnce()) {
    let told = self.told_behind(errors);
    act();
    self.wait_until_told(errors, told);
  }

  /// Returns how many values of that name are told of once all of `errors` are gone.
  fn told_behind(&self, errors: Errors) -> usize {
    self.journal.count(&errors.entry()) + errors.values()
  }

  fn wait_until_told(&self, errors: Errors, times: usize) {
    self.journal.wait_for(&errors.entry(), times);
  }

  /// Lets the parent forget the error that it has decided on. The parent has resumed `leaf` only
  /// after the gate held the thread, so `leaf` holds the last reference now. Then `leaf` goes on.
  fn drop_behind_the_gate(&self, holder: Holder, leaf: &ActorRef) {
    self.ping_parent();
    self.wait_for_drop(holder, || self.journal.note("released"));
    self.journal.wait_behind("leaf answered", || leaf.tell(Ping, leaf.no_sender()));
  }

  fn leaf(&mut self, start_error: Option<ActorError>) -> Props {
    self.leaves += 1;
    let (journal, gate) = (Arc::clone(&self.journal), self.gate.clone());
    let start_error = Arc::new(Mutex::new(start_error));
    let new = move || Leaf { journal: Arc::clone(&journal), gate: gate.clone(), start_error: Arc::clone(&start_error) };
    Props::new(new).with_dispatcher(ONE_THREAD)
  }

  fn leaf_below_parent(&mut self, start_error: Option<ActorError>) -> ActorRef {
    let props = self.leaf(start_error);
    self.child_of_parent(props, format!("{LEAF}{}", self.leaves))
  }

  fn child_of_parent(&self, props: Props, name: String) -> ActorRef {
    Self::child_of(&self.parent, props, name)
  }

  fn child_of(parent: &ActorRef, props: Props, name: String) -> ActorRef {
    let (hand_over, child) = channel();
    parent.tell(Spawn(props, name, hand_over), parent.no_sender());
    child.recv_timeout(TestTimeFactor::from_env().dilated(LIMIT)).expect("the parent starts the child")
  }

  fn leaf_below_guardian(&mut self) -> ActorRef {
    let props = self.leaf(None);
    self.system.actor_of(props)
  }

  /// Sends the target a message whose drop does nothing, and waits until it is handled.
  pub(crate) fn ping(&self) {
    self.journal.wait_behind("answered", || self.target.tell(Ping, self.target.no_sender()));
  }

  fn ping_parent(&self) {
    self.journal.wait_behind("parent answered", || self.parent.tell(Ping, self.parent.no_sender()));
  }

  /// Returns how many values are gone.
  pub(crate) fn dropped(&self) -> usize {
    self.journal.count_where(|noted| noted.starts_with("dropped "))
  }

  /// Returns how many `Error`s tell of the drop of a value.
  pub(crate) fn errors(&self) -> usize {
    self.journal.count_where(|noted| noted.starts_with("error "))
  }

  /// Returns the actor that the last of these `Error`s names.
  pub(crate) fn source(&self) -> Source {
    let Some(source) = self.journal.last_behind("source ") else { return Source::Nobody };
    let parent = self.parent.path().to_string();
    if source == self.target.path().to_string() {
      Source::Target
    } else if [LEAF, RECOVERING, HOOKED].iter().any(|name| source.starts_with(&format!("{parent}/{name}"))) {
      Source::Child
    } else if parent.strip_suffix("parent").is_some_and(|user| source.starts_with(&format!("{user}{KEEPER}"))) {
      Source::Keeper
    } else if parent.strip_suffix("parent").is_some_and(|user| source.starts_with(&format!("{user}{LISTENER}"))) {
      Source::Listener
    } else if parent.strip_suffix("/parent") == Some(source.as_str()) {
      Source::Guardian
    } else if source == parent {
      Source::Parent
    } else {
      panic!("no value of the test belongs to {source}")
    }
  }

  /// Returns how many messages with a value the target has handled.
  pub(crate) fn handled(&self) -> usize {
    self.journal.count("handled")
  }

  /// Returns how many messages without a value the target has handled.
  pub(crate) fn answers(&self) -> usize {
    self.journal.count("answered")
  }

  /// Returns how often a supervisor was asked about a failure of the target or of a leaf.
  pub(crate) fn decisions(&self) -> usize {
    self.journal.count("decided")
  }

  /// Returns how often the target was asked about a failure of its child.
  pub(crate) fn child_decisions(&self) -> usize {
    self.journal.count("child decided")
  }

  /// Returns how many failures with a value were logged.
  pub(crate) fn logged(&self) -> usize {
    self.journal.count("logged")
  }

  /// Returns how many leaves have gone on behind their error.
  pub(crate) fn resumed(&self) -> usize {
    self.journal.count("leaf answered")
  }

  /// Returns how many instances of the target have started.
  pub(crate) fn instances(&self) -> usize {
    self.journal.count("started")
  }

  /// Returns whether the other actors of the system still run.
  pub(crate) fn others_run(&self) -> bool {
    self.ping_parent();
    !self.system.is_terminated()
  }
}
