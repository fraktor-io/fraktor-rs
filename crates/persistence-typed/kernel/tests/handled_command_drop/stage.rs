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

//! A persistent actor whose commands, events and states all panic as they are dropped (#4039).
//!
//! The system runs on the channel boundary, which ends the process for real.

use std::fmt;
use std::num::NonZeroU64;
use std::sync::atomic::{AtomicBool, AtomicIsize, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::{ActorError, FailureCause};
use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::serialization::setup::{SerializationSetup, SerializerDetails};
use fraktor_actor_kernel::kernel::serialization::{
  DeserializeContext, SerializableType, SerializationError, SerializationErrorKind, Serializer, SerializerId,
};
use fraktor_actor_typed_kernel::actor_ref::ActorRef;
use fraktor_actor_typed_kernel::behavior::{Behavior, Behaviors, Signal};
use fraktor_actor_typed_kernel::context::ActorContext;
use fraktor_persistence_kernel::extension::{DurableStateStoreSettings, PersistenceSetup, PluginSettings};
use fraktor_persistence_kernel::journal::AsyncWriteJournal;
use fraktor_persistence_port::PersistencePluginId;
use fraktor_persistence_testkit::dilated;
use fraktor_persistence_testkit::memory::{InMemoryDurableStateStore, InMemoryJournal};
use fraktor_persistence_typed_domain::effector::TypedStashOverflowStrategy;
use fraktor_persistence_typed_kernel::behavior::{Effect as EventEffect, EventSourcedBehavior};
use fraktor_persistence_typed_kernel::durable_state::{DurableStateBehavior, Effect as StateEffect};
use fraktor_persistence_typed_kernel::state::StateSourcedEffectorConfig;
use fraktor_persistence_typed_kernel::{EventAdapter, EventSourcedEffectorConfig, SnapshotAdapter};
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;
use serde::{Deserialize, Serialize};

const DROP_PANIC: &str = "expected panic of the drop of a value";
const REFUSAL: &str = "expected refusal of the serializer";
const CRASH: &str = "expected panic of a function of the user";
/// What every full stash says.
const OVERFLOW: &str = "because stash with capacity [1] is full";

/// How long the actor may take for both commands.
const PATIENCE: Duration = Duration::from_secs(5);

/// How the actor keeps its state.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(tag = "tag")]
pub(super) enum Kind {
  EventSourced,
  StateSourced,
}

impl Kind {
  const ALL: [Self; 2] = [Self::EventSourced, Self::StateSourced];
}

/// What becomes of the first command.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(tag = "tag")]
pub(super) enum End {
  /// The store takes what the command writes.
  Written,
  /// The store takes the other write of the kind: two events at once, or the deletion of the state.
  OtherwiseWritten,
  /// The store takes it, and the actor starts again before the second command.
  Recovered,
  /// The serializer refuses it.
  Refused,
  /// The adapter panics that makes what the store gets.
  Unadapted,
  /// The handler panics.
  Crashed,
  /// The event handler panics that gets the state and the event. A state has none.
  Unapplied,
  /// The tagger panics, with what the store gets already made. A state has none.
  Untagged,
  /// The adapter panics that names what it has made. A state has no such name.
  Unnamed,
  /// The clock panics, with what the store gets already made.
  Undated,
  /// The predicate for a snapshot panics, with what the store gets already made. A state has none.
  Unjudged,
  /// The handler leaves the command unhandled.
  Unhandled,
  /// The handler stashes it, and another one like it finds the stash full.
  Overstashed,
  /// Two commands behind it arrive during its write, and the second one finds the stash full.
  Crowded,
  /// The same, and the actor is to discard what finds the stash full.
  Discarded,
}

impl End {
  const ALL: [Self; 15] = [
    Self::Written,
    Self::OtherwiseWritten,
    Self::Recovered,
    Self::Refused,
    Self::Unadapted,
    Self::Crashed,
    Self::Unapplied,
    Self::Untagged,
    Self::Unnamed,
    Self::Undated,
    Self::Unjudged,
    Self::Unhandled,
    Self::Overstashed,
    Self::Crowded,
    Self::Discarded,
  ];

  /// Whether an actor of `kind` has the function that fails.
  fn is_of(self, kind: Kind) -> bool {
    kind == Kind::EventSourced || !matches!(self, Self::Unapplied | Self::Untagged | Self::Unnamed | Self::Unjudged)
  }

  /// Panics when the function that fails is the one of `end`.
  fn fail_in(self, end: Self) {
    assert!(self != end, "{CRASH}");
  }

  /// Whether the actor has room for one stashed command only.
  fn fills_stash(self) -> bool {
    self == Self::Overstashed || self.is_crowded()
  }

  /// Whether two commands arrive during the write of the first one.
  fn is_crowded(self) -> bool {
    matches!(self, Self::Crowded | Self::Discarded)
  }
}

/// An actor of a kind with what becomes of its first command.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct Case {
  pub(super) kind: Kind,
  pub(super) end: End,
  /// Whether every value of the user panics as it is dropped.
  pub(super) drops_panic: bool,
}

impl Case {
  pub(super) fn all() -> Vec<Self> {
    let ends = Kind::ALL.into_iter().flat_map(|kind| End::ALL.map(|end| (kind, end)));
    let ends = ends.filter(|(kind, end)| end.is_of(*kind));
    ends.flat_map(|(kind, end)| [false, true].map(|drops_panic| Self { kind, end, drops_panic })).collect()
  }
}

/// What the parent of the actor is told.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(tag = "tag")]
pub(super) enum Told {
  Nothing,
  /// The actor has failed with the refusal of the serializer.
  Refusal,
  /// The actor has failed with the panic of one of its functions.
  Crash,
  /// The actor has failed with the overflow of its stash.
  Overflow,
  /// The actor has failed with something else, such as the panic of a drop.
  Other,
}

impl Told {
  fn of(cause: &str) -> Self {
    match cause {
      | cause if cause.contains(DROP_PANIC) => Self::Other,
      | cause if cause.contains(REFUSAL) => Self::Refusal,
      | cause if cause.contains(CRASH) => Self::Crash,
      | cause if cause.contains(OVERFLOW) => Self::Overflow,
      | _ => Self::Other,
    }
  }
}

/// What the system has shown of the two commands.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Shown {
  pub(super) told: Told,
  /// How many commands behind the first one the actor has handled.
  pub(super) followers: usize,
  /// How many commands are still somewhere.
  pub(super) commands_left: isize,
  /// Whether the process, and the other actors in it, go on.
  pub(super) process_runs: bool,
}

impl Shown {
  pub(super) const NOTHING: Self = Self { told: Told::Nothing, followers: 0, commands_left: 0, process_runs: true };

  pub(super) fn parse(line: &str) -> Self {
    let words: Vec<_> = line.split_whitespace().collect();
    let [told, followers, commands_left] = words[..] else {
      panic!("not a result: {line}");
    };
    let all = [Told::Nothing, Told::Refusal, Told::Crash, Told::Overflow, Told::Other];
    Self {
      told: all.into_iter().find(|of| format!("{of:?}") == told).expect("what the parent is told"),
      followers: followers.parse().expect("a count"),
      commands_left: commands_left.parse().expect("a count"),
      process_runs: true,
    }
  }
}

/// The line in which a child process tells its parent what [`Shown::parse`] reads.
impl fmt::Display for Shown {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    let Self { told, followers, commands_left, process_runs: _ } = self;
    write!(f, "{told:?} {followers} {commands_left}")
  }
}

#[derive(Default)]
struct Notes {
  drops_panic: AtomicBool,
  commands: AtomicIsize,
  /// How many of the first commands the handler has decided about.
  first: AtomicUsize,
  /// The actor that gets the commands behind the first one from the handler of that one.
  crowded: Mutex<Option<ActorRef<Order>>>,
  followers: AtomicUsize,
  told: Mutex<Option<String>>,
}

impl Notes {
  /// Sends the commands behind the first one out of its handler, so that they wait behind its write.
  fn send_followers(self: &Arc<Self>) {
    let actor = self.crowded.lock().expect("no panic holds the actor").take();
    let actor = actor.expect("the first command has one handler");
    for _ in 0..2 {
      actor.tell(Order { is_first: false, _value: Value::new(self, true) });
    }
  }

  /// Returns whether the actor is done with both commands, and nobody keeps one.
  fn is_settled(&self) -> bool {
    let has_ended = self.told.lock().expect("no panic holds the cause").is_some();
    (has_ended || self.followers.load(Ordering::SeqCst) > 0) && self.commands.load(Ordering::SeqCst) == 0
  }
}

/// A value of the user in a command, an event or a state. Every copy of it panics as it is dropped.
struct Value {
  notes: Arc<Notes>,
  is_command: bool,
}

impl Value {
  fn new(notes: &Arc<Notes>, is_command: bool) -> Self {
    if is_command {
      notes.commands.fetch_add(1, Ordering::SeqCst);
    }
    Self { notes: Arc::clone(notes), is_command }
  }
}

impl Clone for Value {
  fn clone(&self) -> Self {
    Self::new(&self.notes, self.is_command)
  }
}

impl Drop for Value {
  fn drop(&mut self) {
    if self.is_command {
      self.notes.commands.fetch_sub(1, Ordering::SeqCst);
    }
    assert!(!self.notes.drops_panic.load(Ordering::SeqCst), "{DROP_PANIC}");
  }
}

#[derive(Clone)]
struct Order {
  is_first: bool,
  _value: Value,
}

#[derive(Clone)]
struct Event(#[expect(dead_code, reason = "the event only owns the value")] Value);

#[derive(Clone)]
struct State(#[expect(dead_code, reason = "the state only owns the value")] Value);

/// Hands an event and a state to the store as they are, or panics.
struct AsTheyAre {
  end: End,
}

impl AsTheyAre {
  fn write<T: Clone + Send + Sync + 'static>(&self, value: &T) -> Message {
    self.end.fail_in(End::Unadapted);
    Message::new(value.clone())
  }

  fn read<T: Clone + Send + Sync + 'static>(payload: &Message) -> Result<T, ActorError> {
    payload.downcast_ref::<T>().cloned().ok_or_else(|| ActorError::message("the store has something else"))
  }
}

impl EventAdapter<Event> for AsTheyAre {
  fn adapt_to_journal(&self, event: &Event) -> Message {
    self.write(event)
  }

  fn manifest(&self, _event: &Event) -> String {
    self.end.fail_in(End::Unnamed);
    String::new()
  }

  fn adapt_from_journal(&self, payload: &Message, _manifest: &str) -> Result<Vec<Event>, ActorError> {
    Self::read(payload).map(|event| vec![event])
  }
}

impl SnapshotAdapter<State> for AsTheyAre {
  fn adapt_to_journal(&self, state: &State) -> Message {
    self.write(state)
  }

  fn adapt_from_journal(&self, payload: &Message) -> Result<State, ActorError> {
    Self::read(payload)
  }
}

/// Writes every value as the same bytes, or none of them.
struct Words {
  case: Case,
  notes: Arc<Notes>,
}

impl Serializer for Words {
  fn identifier(&self) -> SerializerId {
    SerializerId::new(4039)
  }

  fn class_name(&self) -> &str {
    "Words"
  }

  fn include_manifest(&self) -> bool {
    false
  }

  fn to_binary(&self, _object: &Message) -> Result<Vec<u8>, SerializationError> {
    if self.case.end == End::Refused {
      return Err(SerializationError::new(SerializationErrorKind::NotSerializable, REFUSAL));
    }
    Ok(vec![1])
  }

  fn deserialize_binary(
    &self,
    _bytes: &[u8],
    _manifest: Option<&SerializableType>,
    _context: &mut DeserializeContext<'_>,
  ) -> Result<Message, SerializationError> {
    let value = Value::new(&self.notes, false);
    Ok(match self.case.kind {
      | Kind::EventSourced => Message::new(Event(value)),
      | Kind::StateSourced => Message::new(State(value)),
    })
  }
}

fn setup(case: Case, notes: &Arc<Notes>) -> ActorSystemSetup {
  let notes = Arc::clone(notes);
  let serialization = SerializationSetup::new(move |context| {
    let types = vec![context.types().register::<State>("State"), context.types().register::<Event>("Event")];
    vec![SerializerDetails::new("words", Arc::new(Words { case, notes: Arc::clone(&notes) }), types)]
  });
  let journal = PluginSettings::new(|_, _| Ok(AsyncWriteJournal::props(InMemoryJournal::new)));
  let persistence = PersistenceSetup::new().with_plugin("memory", journal).with_default_journal("memory");
  ActorSystemSetup::empty().with_setup(serialization).with_setup(persistence)
}

/// An actor whose state changes with its first command only.
fn event_sourced(notes: &Arc<Notes>, end: End) -> Behavior<Order> {
  let handling = Arc::clone(notes);
  let decide = move |_: &State, order: &Order| -> EventEffect<Event, State> {
    if !order.is_first {
      return EventEffect::none().into();
    }
    let event = || Event(Value::new(&handling, false));
    match end {
      | End::OtherwiseWritten => EventEffect::persist_all(vec![event(), event()]).into(),
      | End::Overstashed => EventEffect::stash().into(),
      | End::Crowded | End::Discarded => {
        handling.send_followers();
        EventEffect::persist(event()).into()
      },
      | End::Crashed => panic!("{CRASH}"),
      | End::Unhandled => EventEffect::unhandled().into(),
      | _ => EventEffect::persist(event()).into(),
    }
  };
  let first_state = first_state(notes);
  let apply = move |state: State, _: &Event| {
    // The handler owns the state, so nobody else can keep the panic of its drop inside.
    let mut state = DropOneByOne(Some(state));
    end.fail_in(End::Unapplied);
    state.take().expect("nobody else takes the state out")
  };
  let config = EventSourcedEffectorConfig::new("orders", first_state, apply, AsTheyAre { end })
    .with_tagger(move |_| {
      end.fail_in(End::Untagged);
      Vec::new()
    })
    .with_snapshot_when(move |_, _, _| {
      end.fail_in(End::Unjudged);
      false
    })
    .with_clock(clock(end));
  let noted = noting(notes, decide);
  let behavior = EventSourcedBehavior::from_config(config, move |state, order, _| noted(state, order));
  if end.fills_stash() {
    return behavior
      .with_stash_capacity(NonZeroU64::MIN)
      .with_stash_overflow_failure(end != End::Discarded)
      .into_behavior();
  }
  behavior.into_behavior()
}

fn state_sourced(notes: &Arc<Notes>, end: End, store: &InMemoryDurableStateStore) -> Behavior<Order> {
  let (handling, store) = (Arc::clone(notes), store.clone());
  let decide = move |_: &State, order: &Order| -> StateEffect<State> {
    if !order.is_first {
      return StateEffect::none().into();
    }
    let state = || State(Value::new(&handling, false));
    match end {
      | End::OtherwiseWritten => StateEffect::delete().into(),
      | End::Overstashed => StateEffect::stash().into(),
      | End::Crowded | End::Discarded => {
        handling.send_followers();
        StateEffect::persist(state()).into()
      },
      | End::Crashed => panic!("{CRASH}"),
      | End::Unhandled => StateEffect::unhandled().into(),
      | _ => StateEffect::persist(state()).into(),
    }
  };
  let config = StateSourcedEffectorConfig::new("orders", first_state(notes), AsTheyAre { end })
    .with_durable_state_store_plugin_id(PersistencePluginId::new("memory.state").expect("a name"))
    .with_durable_state_store_plugin_config(DurableStateStoreSettings::new(move |_, _| Ok(store.clone())))
    .with_clock(clock(end));
  let noted = noting(notes, decide);
  let behavior = DurableStateBehavior::from_config(config, move |state, order, _| noted(state, order));
  if end.fills_stash() {
    let strategy = match end {
      | End::Discarded => TypedStashOverflowStrategy::Drop,
      | _ => TypedStashOverflowStrategy::Fail,
    };
    return behavior.with_stash_capacity(NonZeroU64::MIN).with_stash_overflow_strategy(strategy).into_behavior();
  }
  behavior.into_behavior()
}

/// Makes the state before the first command.
fn first_state(notes: &Arc<Notes>) -> impl Fn() -> State + use<> {
  let notes = Arc::clone(notes);
  move || State(Value::new(&notes, false))
}

/// Dates what the store gets.
fn clock(end: End) -> impl Fn() -> u64 {
  move || {
    end.fail_in(End::Undated);
    0
  }
}

/// Notes each command that `decide` has decided about.
fn noting<E>(notes: &Arc<Notes>, decide: impl Fn(&State, &Order) -> E) -> impl Fn(&State, &Order) -> E {
  let notes = Arc::clone(notes);
  move |state, order| {
    let effect = decide(state, order);
    let counter = if order.is_first { &notes.first } else { &notes.followers };
    counter.fetch_add(1, Ordering::SeqCst);
    effect
  }
}

/// Returns the texts of `cause` and of all causes below it.
fn texts_of(cause: &FailureCause) -> Vec<String> {
  let below = cause.cause().cloned().or_else(|| cause.original_cause());
  let text = cause.message().unwrap_or_default().to_owned();
  [vec![text], below.as_ref().map(texts_of).unwrap_or_default()].concat()
}

/// What the parent of the persistent actor does.
#[derive(Clone)]
enum Ask {
  /// Starts the actor.
  Start,
  /// Stops it, and starts it again once it has stopped.
  Restart,
}

type Started = Arc<Mutex<Option<ActorRef<Order>>>>;

/// Starts the persistent actor, and notes the failure of it.
fn parent(notes: &Arc<Notes>, case: Case, started: &Started) -> Behavior<Ask> {
  let (notes, started, store) = (Arc::clone(notes), Arc::clone(started), InMemoryDurableStateStore::new());
  let start = {
    let notes = Arc::clone(&notes);
    let started = Arc::clone(&started);
    move |ctx: &mut dyn ActorContext<Ask>| {
      let behavior = match case.kind {
        | Kind::EventSourced => event_sourced(&notes, case.end),
        | Kind::StateSourced => state_sourced(&notes, case.end, &store),
      };
      let child = ctx.spawn(behavior, "orders");
      ctx.watch(&child);
      *started.lock().expect("no panic holds the child") = Some(child);
    }
  };
  let starts_again = start.clone();
  Behaviors::receive_with_signal(
    move |ctx: &mut dyn ActorContext<Ask>, ask| {
      match ask {
        | Ask::Start => start(ctx),
        | Ask::Restart => {
          let child = started.lock().expect("no panic holds the child").take().expect("the child runs");
          ctx.stop(&child);
        },
      }
      Behaviors::same()
    },
    move |ctx, signal| {
      match signal {
        | Signal::ChildFailed(failed) => {
          *notes.told.lock().expect("no panic holds the cause") = Some(texts_of(failed.cause()).join("\n"));
        },
        | Signal::Terminated(_) => starts_again(ctx),
        | _ => {},
      }
      Behaviors::same()
    },
  )
}

/// Sends two commands to an actor of `case`.
///
/// When the drops panic, they do so from the start of the actor to the end of the system.
///
/// # Panics
///
/// Panics when the actor does not come to one of the states on the way in time.
pub(super) fn handle(case: Case) -> Shown {
  let notes = Arc::new(Notes::default());
  notes.drops_panic.store(case.drops_panic, Ordering::SeqCst);
  let kit = ActorTestKit::with_setup("HandledCommands", setup(case, &notes));
  let started = Started::default();
  let shown = || Shown {
    told: notes.told.lock().expect("no panic holds the cause").as_deref().map_or(Told::Nothing, Told::of),
    followers: notes.followers.load(Ordering::SeqCst),
    commands_left: notes.commands.load(Ordering::SeqCst),
    process_runs: true,
  };
  let run_until = |awaited: &str, is_done: &dyn Fn() -> bool| {
    let deadline = Instant::now() + dilated(PATIENCE);
    loop {
      kit.system().classic().downgrade().run_until_idle();
      if is_done() {
        return;
      }
      if Instant::now() >= deadline {
        // The drops behind this panic must not abort the process, which would hide it.
        notes.drops_panic.store(false, Ordering::SeqCst);
        panic!("{case:?} does not come to this in time: {awaited}. It has shown {:?}", shown());
      }
      thread::sleep(dilated(Duration::from_millis(1)));
    }
  };
  let actor = || started.lock().expect("no panic holds the child").clone();
  let parent = kit.spawn(parent(&notes, case, &started));
  parent.tell(Ask::Start);
  run_until("the parent has started the actor", &|| actor().is_some());
  let order = |is_first| Order { is_first, _value: Value::new(&notes, true) };
  let first = actor().expect("the parent has started it");
  if case.end.is_crowded() {
    *notes.crowded.lock().expect("no panic holds the actor") = Some(first.clone());
  }
  first.tell(order(true));
  if case.end == End::Recovered {
    run_until("the first command is handled and gone", &|| {
      notes.first.load(Ordering::SeqCst) > 0 && notes.commands.load(Ordering::SeqCst) == 0
    });
    parent.tell(Ask::Restart);
    run_until("another actor has taken the place of the first one", &|| actor().is_some_and(|actor| actor != first));
  }
  if case.end == End::Overstashed {
    run_until("the first command is handled", &|| notes.first.load(Ordering::SeqCst) > 0);
    first.tell(order(true));
  }
  let last = actor().expect("the parent has started it");
  if !case.end.is_crowded() {
    last.tell(order(false));
  }
  run_until("the actor is done with the commands, and nobody keeps one", &|| notes.is_settled());
  let shown = shown();
  // The process has to outlive the end of the system as well.
  drop(kit);
  shown
}
