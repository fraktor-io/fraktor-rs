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

//! Values that nobody takes, whose `Drop` may panic on the thread of the sender (#3986, #3953).

use std::any::Any;
use std::fmt;
use std::mem::ManuallyDrop;
use std::panic::{catch_unwind, panic_any, AssertUnwindSafe};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::SenderThreadTrampoline;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::dead_letter::{
  DeadLetter, DeadLetterLogLimit, DeadLetterSettings, DeadLetterSuppression, SuppressedDeadLetter,
};
use fraktor_actor_kernel::kernel::actor::logging::{Error, EventSink, LogEvent, LoggerSpec, LoggersSetup};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Identify, Props};
use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;
use fraktor_actor_kernel::kernel::event::{ActorEventBus, EventClass};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::routing::listeners::{Subscribe, Subscribers};
use fraktor_actor_kernel::kernel::routing::scatter_gather::ScatterGatherFirstCompletedRoutingLogic;
use fraktor_actor_kernel::kernel::routing::selection::SelectedRoutee;
use fraktor_actor_kernel::kernel::routing::{Broadcast, BroadcastRoutingLogic, Routee, Router, RoutingLogic};
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use serde::Deserialize;

/// What a listener panics with.
const LISTENER_PANIC: &str = "expected panic of a listener";
/// What the drop of a value panics with.
pub(crate) const DROP_PANIC: &str = "expected panic of the drop of a value";
/// What the system says when it logs such a panic.
pub(crate) const LOGGED: &str = "swallowing the panic of a value that was dropped because nobody has taken it";

/// A time that no test waits for.
const NEVER: Duration = Duration::from_secs(3600);

/// How many values a subscriber raises. Two that panic in one go end the process.
pub(crate) const LETTERS: usize = 2;

/// How many errors the reader of the log answers with a letter. The right number is one. Without an end here, a
/// log that feeds itself would hang instead of showing what it has done.
const MOST_TOLD: usize = 3;

/// The way that the value goes, at whose end the kernel drops it on the thread of the sender.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(tag = "tag")]
pub(crate) enum Route {
  /// `EventStream::publish`.
  PublishedEvent,
  /// The same, when the stream outlives its system.
  StreamBehindSystem,
  /// `ActorEventBus::publish`, which publishes a clone of the event.
  BusEvent,
  /// `ActorRef::ignore().tell`.
  IgnoredMessage,
  /// `actor.no_sender().tell`.
  MissingSender,
  /// A reference to a path without an actor, when the system is gone.
  PathBehindSystem,
  /// A selection, when the system is gone.
  SelectionBehindSystem,
  /// The dead letters, when the system is gone.
  DeadLettersBehindSystem,
  /// A dead letter to a function that has stopped.
  StoppedFunction,
  /// A selection that goes on behind a pattern, and finds nobody there.
  PatternWithoutMatch,
  /// A selection of `/temp` itself, which is no actor.
  TempContainer,
  /// An `Identify` to a selection without an actor.
  UnansweredIdentify,
  /// A `Broadcast` to a router, whose routees do not keep it.
  BroadcastMessage,
  /// A message that the logic of a router gives to all of these routees.
  RoutedMessage,
  /// A message that `BroadcastRoutingLogic` gives to all routees. The one that listens comes before the last.
  LogicBroadcast,
  /// A message that the logic of a router gives to a group without routees.
  EmptyGroup,
  /// A message that the logic of a router asks all of these routees.
  ScatteredMessage,
  /// A message that a broadcaster gives to its subscribers.
  GossipMessage,
  /// `Routee::Several`, without a router.
  SeveralRoutees,
  /// `SelectedRoutee::Several`, without a router. The routee that listens is the last one.
  SelectedRoutees,
  /// `Routee::NoRoutee`, without a router.
  NoRoutee,
  /// An actor that has stopped. The ways from here on end in the dead letters of a running system.
  StoppedActor,
  /// The dead letters.
  DeadLettersMessage,
  /// The dead letters, inside a `DeadLetter`.
  WrappedDeadLetter,
  /// A function that has stopped.
  StoppedFunctionMessage,
  /// A reference to a path without an actor.
  MissingPath,
  /// A selection without an actor.
  MissingSelection,
  /// The dead letters, for a type that is registered for suppression.
  SuppressedMessage,
  /// `DeadLettersMessage` in a system with the trampoline of the standard library.
  SenderThreadLetter,
}

/// What the listener does, which hears of the value or of its failed drop.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(tag = "tag")]
pub(crate) enum Listener {
  /// Nobody hears of the value.
  Nobody,
  /// A subscriber or a routee hears of the value.
  Hears,
  /// The same, and it panics.
  Panics,
  /// Nobody hears of the value, and the reader of the log panics.
  LogPanics,
  /// Nobody hears of the value. The reader of the log publishes one more value like it at each error.
  LogPublishes,
  /// Nobody hears of the value. The reader of the log tells the dead letters one more value like it at each error.
  LogTells,
  /// A subscriber tells a stopped actor [`LETTERS`] more values when it hears of the first one.
  RaisesLetters,
  /// The same, and it panics behind that.
  RaisesAndPanics,
  /// A subscriber runs the end of an actor with [`LETTERS`] more values in its mailbox when it hears of the
  /// first one.
  CleansUp,
  /// The same, and it panics behind that.
  CleansUpAndPanics,
  /// A subscriber panics at the value, and the reader of the log is that of [`Self::LogTells`].
  PanicsAndLogTells,
}

impl Listener {
  fn panics_at_value(self) -> bool {
    matches!(self, Self::Panics | Self::RaisesAndPanics | Self::CleansUpAndPanics | Self::PanicsAndLogTells)
  }

  fn raises_letters(self) -> bool {
    matches!(self, Self::RaisesLetters | Self::RaisesAndPanics)
  }

  fn cleans_up(self) -> bool {
    matches!(self, Self::CleansUp | Self::CleansUpAndPanics)
  }
}

/// Which panic has reached the sender.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
pub(crate) enum Raised {
  NoPanic,
  ByListener,
  ByDrop,
  /// The process has ended.
  Aborted,
}

impl Raised {
  fn of(outcome: thread::Result<()>) -> Self {
    let Err(payload) = outcome else {
      return Self::NoPanic;
    };
    match payload.downcast_ref::<&'static str>().copied() {
      | Some(LISTENER_PANIC) => Self::ByListener,
      | Some(DROP_PANIC) => Self::ByDrop,
      | other => panic!("an unexpected panic: {other:?}"),
    }
  }
}

/// What the sender and the listeners have got.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Shown {
  /// How often a listener has heard of the value.
  pub(crate) heard: usize,
  /// How many errors the log of the system has got.
  pub(crate) errors: usize,
  /// How often the value is gone.
  pub(crate) dropped: usize,
  /// How many values of the reader of the log are gone.
  pub(crate) answers: usize,
  /// How many values that the subscriber has raised are gone.
  pub(crate) letters: usize,
  /// Which panic has reached the sender.
  pub(crate) raised: Raised,
}

impl Shown {
  pub(crate) const NOTHING: Self =
    Self { heard: 0, errors: 0, dropped: 0, answers: 0, letters: 0, raised: Raised::NoPanic };

  /// Reads the line that a child process has written.
  pub(crate) fn parse(line: &str) -> Self {
    let words: Vec<_> = line.split_whitespace().collect();
    let [heard, errors, dropped, answers, letters, raised] = words[..] else {
      panic!("not a result: {line}");
    };
    let count = |word: &str| word.parse().expect("a count");
    let panics = [Raised::NoPanic, Raised::ByListener, Raised::ByDrop];
    Self {
      heard: count(heard),
      errors: count(errors),
      dropped: count(dropped),
      answers: count(answers),
      letters: count(letters),
      raised: panics.into_iter().find(|of| format!("{of:?}") == raised).expect("a panic, or none"),
    }
  }
}

/// The line in which a child process tells its parent what [`Shown::parse`] reads.
impl fmt::Display for Shown {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    let Self { heard, errors, dropped, answers, letters, raised } = self;
    write!(f, "{heard} {errors} {dropped} {answers} {letters} {raised:?}")
  }
}

/// A value of the user.
#[derive(Clone)]
pub(crate) struct Value {
  panics: bool,
  dropped: Arc<AtomicUsize>,
}

impl Drop for Value {
  fn drop(&mut self) {
    self.dropped.fetch_add(1, Ordering::SeqCst);
    if self.panics {
      panic_any(DROP_PANIC);
    }
  }
}

/// It takes effect in a system that has registered the type.
impl DeadLetterSuppression for Value {}

/// A logic that gives each message to all routees of a router, or to none of them.
struct Group {
  is_empty: bool,
}

impl RoutingLogic for Group {
  fn select<'a>(&self, _message: &Message, routees: &'a [Routee]) -> SelectedRoutee<'a> {
    if self.is_empty {
      return SelectedRoutee::Several(&[]);
    }
    SelectedRoutee::Owned(Routee::Several(DropOneByOne(routees.to_vec())))
  }
}

/// Lets an actor stop itself. What waits behind it in the mailbox is left there.
struct Leave;

/// An actor without children.
struct Idle;

impl Actor for Idle {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<Leave>() {
      let own = context.self_ref();
      context.stop(&own);
    }
    Ok(())
  }
}

/// A sink that only takes what the system hands to it.
struct Sink;

impl EventSink for Sink {
  fn publish(&self, _event: &dyn LogEvent) {}

  fn as_any(&self) -> &(dyn Any + Send + Sync) {
    self
  }
}

/// What the listeners and the drops of the values have counted.
#[derive(Default)]
struct Counts {
  heard: AtomicUsize,
  errors: AtomicUsize,
  dropped: Arc<AtomicUsize>,
  answers: Arc<AtomicUsize>,
  letters: Arc<AtomicUsize>,
}

/// Sends one value along `route`, whose drop panics when `drop_panics` says so, and returns what it has shown.
/// Everything runs on this thread: the listeners are functions.
pub(crate) fn send(route: Route, listener: Listener, drop_panics: bool) -> Shown {
  send_in(route, listener, drop_panics, |_| {})
}

/// The same in a system with an event sink, which is handed each dead letter behind the subscribers.
pub(crate) fn send_beside_a_sink(route: Route, listener: Listener, drop_panics: bool) -> Shown {
  send_in(route, listener, drop_panics, |system| system.set_event_sink(Arc::new(Sink)))
}

fn send_in(route: Route, listener: Listener, drop_panics: bool, prepare: fn(&ActorSystem)) -> Shown {
  let counts = Arc::new(Counts::default());
  let system = start(&counts, listener, drop_panics);
  prepare(&system);
  let value = Value { panics: drop_panics, dropped: Arc::clone(&counts.dropped) };
  let outcome = send_along(route, listener, system, &counts, value);
  Shown {
    heard: counts.heard.load(Ordering::SeqCst),
    errors: counts.errors.load(Ordering::SeqCst),
    dropped: counts.dropped.load(Ordering::SeqCst),
    answers: counts.answers.load(Ordering::SeqCst),
    letters: counts.letters.load(Ordering::SeqCst),
    raised: Raised::of(outcome),
  }
}

/// Creates a system whose loggers are no actors, so that the thread of the caller runs and drops everything.
/// The listener for dead letters is one too. It would keep the value, and is off.
fn new_system() -> ActorSystem {
  let setup = ActorSystemSetup::empty()
    .with_setup(LoggersSetup::defaults().with_loggers(vec![LoggerSpec::standard_out_logger()]))
    .with_setup(DeadLetterSettings::new(DeadLetterLogLimit::Off, None));
  ActorSystem::with_setup("OrphanDrops", Arc::new(ChannelBoundary::new()), setup)
}

/// An error that the log has got: its text, and that of its cause.
pub(crate) type Logged = (String, Option<String>);

/// Publishes what `event` makes of a value whose drop panics, and returns what the log has got, and how
/// often the value is gone.
pub(crate) fn publish<E: Send + Sync + 'static>(event: impl FnOnce(Value) -> E) -> (Vec<Logged>, usize) {
  let mut system = new_system();
  let logged = Arc::new(Mutex::new(Vec::new()));
  let lines = Arc::clone(&logged);
  let reader = system.function_ref("reader", move |_: Option<&ActorRef>, message: Message| {
    let error = message.downcast_ref::<Error>().expect("it has subscribed to nothing else");
    let text = error.message().expect("a text").to_string();
    lines.lock().expect("no panic holds the lines").push((text, error.cause_message().map(ToString::to_string)));
  });
  assert!(system.event_stream().subscribe(Some(reader), EventClass::of::<Error>()), "it is a new subscription");
  let dropped = Arc::new(AtomicUsize::new(0));
  system.event_stream().publish(event(Value { panics: true, dropped: Arc::clone(&dropped) }));
  let lines = logged.lock().expect("no panic holds the lines").clone();
  (lines, dropped.load(Ordering::SeqCst))
}

/// Starts a system whose log counts the errors, and does what `listener` says at each of them.
fn start(counts: &Arc<Counts>, listener: Listener, drop_panics: bool) -> ActorSystem {
  let mut system = new_system();
  let (counts, weak) = (Arc::clone(counts), system.downgrade());
  let reader = system.function_ref("reader", move |_: Option<&ActorRef>, message: Message| {
    if !message.downcast_ref::<Error>().is_some_and(LogEvent::has_throwable) {
      return;
    }
    let earlier = counts.errors.fetch_add(1, Ordering::SeqCst);
    match listener {
      | Listener::LogPanics => panic_any(LISTENER_PANIC),
      | Listener::LogPublishes => {
        let stream = weak.event_stream().expect("the system runs");
        stream.publish(Value { panics: drop_panics, dropped: Arc::clone(&counts.answers) });
      },
      | Listener::LogTells | Listener::PanicsAndLogTells if earlier < MOST_TOLD => {
        let dead_letters = weak.dead_letters();
        let letter = Value { panics: drop_panics, dropped: Arc::clone(&counts.answers) };
        dead_letters.tell(letter, dead_letters.no_sender());
      },
      | _ => {},
    }
  });
  assert!(system.event_stream().subscribe(Some(reader), EventClass::of::<Error>()), "it is a new subscription");
  system
}

/// Returns the function that hears of the value, where `listener` is one.
fn subscriber(system: &mut ActorSystem, listener: Listener, counts: &Arc<Counts>) -> Option<ActorRef> {
  let counts = Arc::clone(counts);
  matches!(listener, Listener::Hears | Listener::Panics).then(|| {
    system.function_ref("subscriber", move |_: Option<&ActorRef>, message: Message| {
      assert!(message.is::<Value>(), "it has subscribed to nothing else");
      counts.heard.fetch_add(1, Ordering::SeqCst);
      if listener == Listener::Panics {
        panic_any(LISTENER_PANIC);
      }
    })
  })
}

/// Subscribes the function that hears of each dead letter, where `listener` is one.
fn hear_letters(system: &mut ActorSystem, listener: Listener, counts: &Arc<Counts>, panics: bool) {
  if matches!(listener, Listener::Nobody | Listener::LogPanics | Listener::LogPublishes | Listener::LogTells) {
    return;
  }
  let actor = if listener.cleans_up() { running_actor(system) } else { stopped_actor(system) };
  let (counts, weak) = (Arc::clone(counts), system.downgrade());
  let raises = AtomicBool::new(listener.raises_letters() || listener.cleans_up());
  let subscriber = system.function_ref("letters", move |_: Option<&ActorRef>, message: Message| {
    let letter = message.downcast_ref::<DeadLetter>().map(DeadLetter::message);
    let value = letter.or_else(|| message.downcast_ref::<SuppressedDeadLetter>().map(SuppressedDeadLetter::message));
    // The end of a system leaves letters of its own.
    if !value.is_some_and(Message::is::<Value>) {
      return;
    }
    counts.heard.fetch_add(1, Ordering::SeqCst);
    if raises.swap(false, Ordering::SeqCst) {
      if listener.cleans_up() {
        actor.tell(Leave, actor.no_sender());
      }
      for _ in 0..LETTERS {
        actor.tell(Value { panics, dropped: Arc::clone(&counts.letters) }, actor.no_sender());
      }
      if listener.cleans_up() {
        // The mailbox is cleaned up here, on the thread that still publishes the first value.
        weak.run_until_idle();
        assert!(actor.is_terminated(), "the actor has stopped");
        assert_eq!(counts.letters.load(Ordering::SeqCst), 0, "what the mailbox has left waits for its turn");
      }
    }
    if listener.panics_at_value() {
      panic_any(LISTENER_PANIC);
    }
  });
  for letters in [EventClass::of::<DeadLetter>(), EventClass::of::<SuppressedDeadLetter>()] {
    assert!(system.event_stream().subscribe(Some(subscriber.clone()), letters), "it is a new subscription");
  }
}

/// Returns an actor that has started.
fn running_actor(system: &mut ActorSystem) -> ActorRef {
  let actor = system.try_actor_of(Props::new(|| Idle), None).expect("a name of its own");
  system.run_until_idle();
  actor
}

/// Returns an actor that has stopped.
fn stopped_actor(system: &mut ActorSystem) -> ActorRef {
  let actor = running_actor(system);
  system.stop(&actor);
  system.run_until_idle();
  assert!(actor.is_terminated(), "the actor has stopped");
  actor
}

/// Drops `system`, and waits until no thread of it holds the rest of it.
fn end(system: ActorSystem) {
  let weak = system.downgrade();
  drop(system);
  let time = TestTimeFactor::from_env();
  let deadline = Instant::now() + time.dilated(Duration::from_secs(10));
  while weak.event_stream().is_some() {
    assert!(Instant::now() < deadline, "the system is still there");
    thread::sleep(time.dilated(Duration::from_millis(1)));
  }
}

/// Brings `value` to the end of `route`, and returns the panic that has come back.
fn send_along(
  route: Route,
  listener: Listener,
  mut system: ActorSystem,
  counts: &Arc<Counts>,
  value: Value,
) -> thread::Result<()> {
  let tell = |to: &ActorRef, value: Value| catch_unwind(AssertUnwindSafe(|| to.tell(value, to.no_sender())));
  let missing = "fraktor://OrphanDrops/user/missing";
  match route {
    | Route::PublishedEvent => {
      let stream = system.event_stream();
      if let Some(subscriber) = subscriber(&mut system, listener, counts) {
        assert!(stream.subscribe(Some(subscriber), EventClass::of::<Value>()), "it is a new subscription");
      }
      catch_unwind(AssertUnwindSafe(|| stream.publish(value)))
    },
    | Route::StreamBehindSystem => {
      let stream = system.event_stream();
      end(system);
      catch_unwind(AssertUnwindSafe(|| stream.publish(value)))
    },
    | Route::BusEvent => {
      let classifier = system.dead_letters();
      let to = classifier.clone();
      let mut bus =
        ActorEventBus::new(system.downgrade(), system.event_stream(), "bus", false, move |_: &Value| to.clone());
      if let Some(subscriber) = subscriber(&mut system, listener, counts) {
        assert!(bus.subscribe(subscriber, classifier), "it is a new subscription");
      }
      // The caller keeps its own event. The clone of the bus is the one that counts.
      let event = ManuallyDrop::new(value);
      catch_unwind(AssertUnwindSafe(|| bus.publish(&event)))
    },
    | Route::IgnoredMessage => tell(&ActorRef::ignore(), value),
    | Route::MissingSender => tell(&system.dead_letters().no_sender(), value),
    | Route::PathBehindSystem => {
      let reference = system.resolve_actor_ref_str(missing);
      end(system);
      tell(&reference, value)
    },
    | Route::SelectionBehindSystem => {
      let selection = system.actor_selection_from_string("/user/missing");
      end(system);
      catch_unwind(AssertUnwindSafe(|| selection.tell(value, ActorRef::ignore().no_sender())))
    },
    | Route::DeadLettersBehindSystem => {
      let dead_letters = system.dead_letters();
      end(system);
      tell(&dead_letters, value)
    },
    | Route::StoppedFunction => {
      let function = system.function_ref("stopped", |_: Option<&ActorRef>, _: Message| panic!("it has stopped"));
      system.stop(&function);
      let letter = DeadLetter::new(value, function.clone(), function.clone());
      catch_unwind(AssertUnwindSafe(|| function.tell(letter, function.no_sender())))
    },
    | Route::PatternWithoutMatch | Route::TempContainer => {
      // Only behind two matches or more does a pattern leave a miss without a dead letter.
      for name in ["first", "second"] {
        system.try_actor_of(Props::new(|| Idle), Some(name)).expect("the name is free");
      }
      let path = if route == Route::TempContainer { "/temp" } else { "/user/*/missing" };
      let selection = system.actor_selection_from_string(path);
      catch_unwind(AssertUnwindSafe(|| selection.tell(value, ActorRef::ignore().no_sender())))
    },
    | Route::BroadcastMessage
    | Route::RoutedMessage
    | Route::LogicBroadcast
    | Route::EmptyGroup
    | Route::ScatteredMessage
    | Route::SeveralRoutees
    | Route::SelectedRoutees => {
      let ignores = || Some(ActorRef::ignore());
      let behind = ignores().filter(|_| route == Route::LogicBroadcast);
      let routees: Vec<_> = [ignores(), subscriber(&mut system, listener, counts), behind]
        .into_iter()
        .flatten()
        .map(Routee::ActorRef)
        .collect();
      let (sender, dead_letters) = (system.dead_letters(), system.dead_letters());
      let logic: Arc<dyn RoutingLogic> = match route {
        | Route::ScatteredMessage => Arc::new(ScatterGatherFirstCompletedRoutingLogic::new(NEVER)),
        | Route::LogicBroadcast => Arc::new(BroadcastRoutingLogic::new()),
        | _ => Arc::new(Group { is_empty: route == Route::EmptyGroup }),
      };
      let router = Router::new(logic, routees.clone());
      catch_unwind(AssertUnwindSafe(|| match route {
        | Route::BroadcastMessage => router.route(Message::new(Broadcast::new(value)), sender, &dead_letters),
        | Route::SeveralRoutees => Routee::Several(DropOneByOne(routees)).send(Message::new(value), sender),
        | Route::SelectedRoutees => SelectedRoutee::Several(&routees).send(Message::new(value), sender),
        | _ => router.route(Message::new(value), sender, &dead_letters),
      }))
    },
    | Route::GossipMessage => {
      let mut subscribers = Subscribers::new();
      if let Some(subscriber) = subscriber(&mut system, listener, counts) {
        assert!(subscribers.handle_management(&Message::new(Subscribe::new(subscriber))), "it is a subscription");
      }
      catch_unwind(AssertUnwindSafe(|| subscribers.broadcast_with_sender(value, system.dead_letters())))
    },
    | Route::NoRoutee => {
      catch_unwind(AssertUnwindSafe(|| Routee::NoRoutee.send(Message::new(value), system.dead_letters())))
    },
    | Route::UnansweredIdentify => {
      let selection = system.actor_selection_from_string("/user/missing");
      catch_unwind(AssertUnwindSafe(|| selection.tell(Identify::new(value), ActorRef::ignore().no_sender())))
    },
    | Route::StoppedActor
    | Route::DeadLettersMessage
    | Route::WrappedDeadLetter
    | Route::StoppedFunctionMessage
    | Route::MissingPath
    | Route::MissingSelection
    | Route::SuppressedMessage
    | Route::SenderThreadLetter => {
      hear_letters(&mut system, listener, counts, value.panics);
      send_to_dead_letters(route, &mut system, value)
    },
  }
}

/// Brings `value` to the dead letters of `system`, and returns the panic that has come back.
fn send_to_dead_letters(route: Route, system: &mut ActorSystem, value: Value) -> thread::Result<()> {
  let missing = "/user/missing";
  let dead_letters = system.dead_letters();
  let target = match route {
    | Route::StoppedActor => stopped_actor(system),
    | Route::StoppedFunctionMessage => {
      let function = system.function_ref("stopped", |_: Option<&ActorRef>, _: Message| panic!("it has stopped"));
      system.stop(&function);
      function
    },
    | Route::MissingPath => system.resolve_actor_ref_str(&format!("fraktor://OrphanDrops{missing}")),
    | Route::MissingSelection => {
      let selection = system.actor_selection_from_string(missing);
      return catch_unwind(AssertUnwindSafe(|| selection.tell(value, dead_letters.no_sender())));
    },
    | Route::SuppressedMessage => {
      system.register_dead_letter_suppression::<Value>();
      dead_letters
    },
    | _ => dead_letters,
  };
  if route == Route::SenderThreadLetter {
    system.set_dead_letter_trampoline(Arc::new(SenderThreadTrampoline::new()));
  }
  let message = match route {
    | Route::WrappedDeadLetter => Message::new(DeadLetter::new(value, target.clone(), target.clone())),
    | _ => Message::new(value),
  };
  catch_unwind(AssertUnwindSafe(|| target.tell(message, target.no_sender())))
}
