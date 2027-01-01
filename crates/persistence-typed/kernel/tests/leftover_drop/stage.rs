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

//! A persistent actor that ends while values wait in it whose `Drop` panics (#3933, #3906), or that goes on
//! after a state whose `Drop` panics has been replaced (#3997), or that recovers from events whose `Drop`
//! panics (#4016). The test drives the system on its own thread.

use std::panic::{self, AssertUnwindSafe};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef as ClassicActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::logging::{Error as ErrorEvent, LogEvent};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_typed_kernel::actor_ref::ActorRef;
use fraktor_actor_typed_kernel::behavior::{Behavior, Behaviors, ExtensibleBehavior, Signal, SupervisorStrategy};
use fraktor_actor_typed_kernel::context::ActorContext;
use fraktor_actor_typed_kernel::stash::StashBuffer;
use fraktor_persistence_kernel::extension::PluginSettings;
use fraktor_persistence_kernel::snapshot::SnapshotStore;
use fraktor_persistence_port::durable_state::DurableStateRecord;
use fraktor_persistence_port::journal::{JournalPort, JournalRecord, JournalWriteBatch};
use fraktor_persistence_port::PersistencePluginId;
use fraktor_persistence_typed_kernel::signal::EffectorSignal;
use fraktor_persistence_typed_kernel::state::{StateEffectorSignal, StateSourcedEffector, StateSourcedEffectorConfig};
use fraktor_persistence_typed_kernel::{
  EventAdapter, EventSourcedEffector, EventSourcedEffectorConfig, SnapshotAdapter,
};
use serde::{Deserialize, Serialize};

use super::held_snapshots::HeldSnapshots;
use crate::effector::{persistence_setup, run_until_idle, test_kit_with_setup, Answer, HeldJournal, TestKit};
use crate::state_sourced_effector::{now, HeldStore, InStore};

/// A backoff that never ends in a test.
const NEVER: Duration = Duration::from_secs(3600);

/// The persistence ID of the aggregate.
const ORDERS: &str = "orders";

/// The serializer of a `String`.
const TEXT: i32 = 20;

const SNAPSHOT_STORE: &str = "held-snapshots";

/// What the event handler panics with.
const HANDLER_FAILURE: &str = "the event handler fails";

/// What a value of the user belongs to.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Owner {
  /// A command that waits for the store.
  Command,
  /// An event or the callback of the open write.
  Write,
  /// An event that the event adapter makes during a recovery.
  Replayed,
  /// A state of the aggregate, before the open write or after it.
  State,
  /// The function of an unstash that the aggregate asked for. Its drop panics from the beginning.
  Unstash,
}

/// How the aggregate keeps its state.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(tag = "tag")]
pub(super) enum Kind {
  EventSourced,
  StateSourced,
}

/// What the aggregate does during a write, when its message adapter fails.
#[derive(Clone, Copy, Default)]
enum Reaction {
  /// Asks for two unstashes, and handles the failure or leaves it unhandled.
  #[default]
  LeaveUnstashes,
  KeepUnstashes,
  /// Asks for another write, which the effector refuses.
  WriteAgain,
}

/// What the drops, the signals and the watchers have told.
#[derive(Default)]
struct Journal {
  /// The owners whose drops panic from now on.
  armed: Vec<Owner>,
  /// Whether the user's code refuses the next write, after the state for it has been made.
  refuses_writes: bool,
  /// The owners of the values that are gone. The drops of states count from the arming on, because a
  /// write that succeeds before drops the state that it replaces.
  dropped: Vec<Owner>,
  reaction: Reaction,
  /// Whether the aggregate deletes its state now. The initial state that it makes for that owns a value.
  deletes: bool,
  errors: usize,
  /// How many `Error`s name the failure of the event handler.
  handler_errors: usize,
  pre_restarts: usize,
  post_stops: usize,
  parent_told: usize,
  watcher_told: usize,
  answers: usize,
  /// How often the callback of a write ran.
  continued: usize,
  /// How many commands with a value got to their handler.
  handled: usize,
  /// How many readers of the state got their answer.
  answered_reads: usize,
  /// The handle of the last event-sourced aggregate that has recovered.
  effector: Option<EventSourcedEffector<Tally, Event, Order>>,
}

#[derive(Clone, Default)]
pub(super) struct Notes(Arc<Mutex<Journal>>);

impl Notes {
  fn with<R>(&self, body: impl FnOnce(&mut Journal) -> R) -> R {
    body(&mut self.0.lock().expect("no panic holds the journal"))
  }

  pub(super) fn arm(&self) {
    self.with(|journal| journal.armed = vec![Owner::Command, Owner::Write, Owner::State]);
  }

  /// Lets only the drops of states panic. The handlers of the user get the other values, and a panic
  /// there is a failure of the handler.
  pub(super) fn arm_states(&self) {
    self.with(|journal| journal.armed = vec![Owner::State]);
  }

  /// Lets the drops of replayed events and of states panic.
  fn arm_replayed_events(&self) {
    self.with(|journal| journal.armed = vec![Owner::Replayed, Owner::State]);
  }

  fn assert_accepted(&self) {
    assert!(!self.with(|journal| journal.refuses_writes), "the write is refused");
  }

  pub(super) fn dropped(&self, owner: Owner) -> usize {
    self.with(|journal| journal.dropped.iter().filter(|dropped| **dropped == owner).count())
  }

  pub(super) fn value(&self, owner: Owner) -> Held {
    Held { owner, notes: self.clone() }
  }

  /// Notes a signal that the aggregate leaves to the configured handler, and returns whether that one
  /// handles it.
  fn signal(&self, signal: &Signal) -> bool {
    self.with(|journal| match signal {
      | Signal::PreRestart => journal.pre_restarts += 1,
      | Signal::PostStop => journal.post_stops += 1,
      | _ => {},
    });
    !matches!(signal, Signal::MessageAdaptionFailure(_))
  }

  /// Counts the `Error`s that the system and the supervisor of the aggregate log.
  fn listen(&self, system: &ActorSystem) {
    let notes = self.clone();
    let listener = system.downgrade().function_ref("errors", move |_: Option<&ClassicActorRef>, event: Message| {
      let text = event.downcast_ref::<ErrorEvent>().and_then(LogEvent::message).unwrap_or_default();
      let (drop_failed, handler_failed) = (text.contains("panics (expected)"), text.contains(HANDLER_FAILURE));
      notes.with(|journal| {
        journal.errors += usize::from(drop_failed);
        journal.handler_errors += usize::from(handler_failed);
      });
    });
    system.event_stream().subscribe(Some(listener), EventClass::of::<ErrorEvent>());
  }
}

/// A value of the user. Once the notes are armed its drop panics, whoever drops it. That of an unstash
/// always does.
pub(super) struct Held {
  owner: Owner,
  notes: Notes,
}

impl Drop for Held {
  fn drop(&mut self) {
    let panics = self.notes.with(|journal| {
      if !journal.armed.is_empty() || self.owner != Owner::State {
        journal.dropped.push(self.owner);
      }
      journal.armed.contains(&self.owner) || self.owner == Owner::Unstash
    });
    assert!(!panics, "the drop of a {:?} value panics (expected)", self.owner);
  }
}

/// A state, which owns a value once an event has been applied to it.
struct Tally(Option<Held>);

impl Clone for Tally {
  fn clone(&self) -> Self {
    Self(self.0.as_ref().map(|held| held.notes.value(held.owner)))
  }
}

enum Event {
  /// Moves the state on, so that the confirmed state owns a value.
  Plain,
  Holding {
    #[expect(dead_code, reason = "the value is only kept until the event goes")]
    held: Held,
    takes_snapshot: bool,
  },
  /// An event that the adapter makes from a stored one.
  Replayed(#[expect(dead_code, reason = "the value is only kept until the event goes")] Held),
}

#[derive(Clone)]
enum Order {
  Keep(#[expect(dead_code, reason = "the value is only kept until the command goes")] Arc<Held>),
  /// Writes without a value.
  Prepare,
  /// Writes, and leaves values in what the write holds.
  Write(Write),
  /// Fails while other commands wait behind it.
  Crash,
  /// Waits in the stash of the aggregate, and does nothing.
  Idle,
  /// Asks for two unstashes, which hand out their messages at once.
  Unstash,
  /// Asks for two unstashes, and stops the actor.
  Quit {
    clears_stash: bool,
  },
}

/// A message for the adapter of the aggregate, which fails for every one.
struct Alien;

/// The behavior of the aggregate. It has a stash of its own.
struct Orders {
  stash: StashBuffer<Order>,
  notes: Notes,
  /// Handles the orders that write.
  write: Box<WriteHandler>,
}

impl Orders {
  fn behavior(
    ctx: &mut dyn ActorContext<Order>,
    notes: &Notes,
    adapter: &Adapter,
    write: impl Fn(&mut dyn ActorContext<Order>, Order) -> Outcome + Send + Sync + 'static,
  ) -> Behavior<Order> {
    let adapted = ctx.message_adapter(|_: Alien| panic!("the adapter fails"));
    *adapter.lock().expect("adapter") = Some(adapted);
    let orders = Self { stash: StashBuffer::new(8), notes: notes.clone(), write: Box::new(write) };
    Behavior::from_extensible(Arc::new(orders))
  }

  /// Asks for two unstashes of one message each. Each passes its message through a function that owns a
  /// value.
  fn unstash_twice(&self, ctx: &mut dyn ActorContext<Order>) -> Result<(), ActorError> {
    for _ in 0..2 {
      self.stash.stash(Order::Idle);
    }
    for _ in 0..2 {
      let held = self.notes.value(Owner::Unstash);
      self.stash.try_unstash(ctx, Behaviors::same(), 1, move |order| {
        let _held = &held;
        order
      })?;
    }
    Ok(())
  }
}

impl ExtensibleBehavior<Order> for Orders {
  fn receive(&self, ctx: &mut dyn ActorContext<Order>, order: Order) -> Outcome {
    match order {
      | Order::Keep(_) => {
        self.notes.with(|journal| journal.handled += 1);
        Ok(Behaviors::same())
      },
      | Order::Idle => Ok(Behaviors::same()),
      | Order::Crash => Err(ActorError::message("the handler fails")),
      | Order::Unstash => self.unstash_twice(ctx).map(|()| Behaviors::same()),
      | Order::Quit { clears_stash } => {
        self.unstash_twice(ctx)?;
        if clears_stash {
          self.stash.clear();
        }
        Ok(Behaviors::stopped())
      },
      | order => (self.write)(ctx, order),
    }
  }

  fn receive_signal(&self, ctx: &mut dyn ActorContext<Order>, signal: &Signal) -> Outcome {
    if !matches!(signal, Signal::MessageAdaptionFailure(_)) {
      return Ok(Behaviors::unhandled());
    }
    match self.notes.with(|journal| journal.reaction) {
      | Reaction::LeaveUnstashes => self.unstash_twice(ctx).map(|()| Behaviors::unhandled()),
      | Reaction::KeepUnstashes => self.unstash_twice(ctx).map(|()| Behaviors::same()),
      | Reaction::WriteAgain => {
        assert!((self.write)(ctx, Order::Prepare).is_err(), "the effector refuses a write during another one");
        Ok(Behaviors::same())
      },
    }
  }
}

struct AsText {
  notes: Notes,
  /// Whether a state that the store gives back owns a value.
  loads_value: bool,
  /// How many events with a value a stored event becomes. Without any it becomes a plain one.
  replays: usize,
}

impl EventAdapter<Event> for AsText {
  fn adapt_to_journal(&self, _: &Event) -> Message {
    Message::new("event".to_owned())
  }

  fn manifest(&self, _: &Event) -> String {
    String::new()
  }

  fn adapt_from_journal(&self, _: &Message, _: &str) -> Result<Vec<Event>, ActorError> {
    if self.replays == 0 {
      return Ok(vec![Event::Plain]);
    }
    Ok((0..self.replays).map(|_| Event::Replayed(self.notes.value(Owner::Replayed))).collect())
  }
}

impl SnapshotAdapter<Tally> for AsText {
  fn adapt_to_journal(&self, _: &Tally) -> Message {
    self.notes.assert_accepted();
    Message::new("state".to_owned())
  }

  fn adapt_from_journal(&self, _: &Message) -> Result<Tally, ActorError> {
    Ok(Tally(self.loads_value.then(|| self.notes.value(Owner::State))))
  }
}

type Outcome = Result<Behavior<Order>, ActorError>;
type WriteHandler = dyn Fn(&mut dyn ActorContext<Order>, Order) -> Outcome + Send + Sync;
/// The adapter that the aggregate has registered.
type Adapter = Arc<Mutex<Option<ActorRef<Alien>>>>;

/// How the aggregate starts, and what it does after a failure of the store.
#[derive(Clone, Copy, Eq, PartialEq)]
enum Plan {
  /// Restarts without its commands.
  Restart,
  /// Waits with its commands for ever.
  BackOff,
  /// The store holds a state already, which replaces the initial one.
  Stored,
  /// The journal holds an event already, which the adapter turns into `events` events. The event handler
  /// fails for each of them when it `refuses` them.
  Replay { events: usize, refuses: bool },
  /// There is no store, so the aggregate fails to start.
  WithoutStore,
}

impl Plan {
  /// The state before the first event, and after a deletion. It owns a value when the aggregate never
  /// writes, or deletes its state.
  fn initial(self, notes: &Notes) -> impl Fn() -> Tally + Send + Sync + 'static {
    let (owns_value, notes) = (matches!(self, Self::Stored | Self::WithoutStore), notes.clone());
    move || Tally((owns_value || notes.with(|journal| journal.deletes)).then(|| notes.value(Owner::State)))
  }

  fn adapter(self, notes: &Notes) -> AsText {
    let replays = if let Self::Replay { events, .. } = self { events } else { 0 };
    AsText { notes: notes.clone(), loads_value: self == Self::Stored, replays }
  }
}

/// The callback of a write. It drops `callback` when it returns.
fn go_on(notes: &Notes, _callback: Held) -> Behavior<Order> {
  notes.with(|journal| journal.continued += 1);
  Behaviors::same()
}

fn missing_plugin() -> PersistencePluginId {
  PersistencePluginId::new("missing").expect("a plugin ID")
}

fn event_sourced(notes: &Notes, plan: Plan, adapter: &Adapter) -> Behavior<Order> {
  let (applied, tagged, signals, adapter) = (notes.clone(), notes.clone(), notes.clone(), Arc::clone(adapter));
  let refuses = matches!(plan, Plan::Replay { refuses: true, .. });
  let apply = move |state: Tally, event: &Event| {
    assert!(!(refuses && matches!(event, Event::Replayed(_))), "{HANDLER_FAILURE}");
    Tally(state.0.or_else(|| Some(applied.value(Owner::State))))
  };
  let mut config = EventSourcedEffectorConfig::new(ORDERS, plan.initial(notes), apply, plan.adapter(notes))
    .with_snapshot_adapter(plan.adapter(notes))
    .with_snapshot_when(|_, event, _| matches!(event, Event::Holding { takes_snapshot: true, .. }))
    .with_tagger(move |_| {
      tagged.assert_accepted();
      Vec::new()
    })
    .with_signal_handler(move |_, signal| {
      Ok(if let EffectorSignal::Actor(signal) = signal { signals.signal(signal) } else { true })
    });
  let notes = notes.clone();
  config = match plan {
    | Plan::BackOff => config.with_on_persist_failure(SupervisorStrategy::restart_with_backoff(NEVER, NEVER, 0.0)),
    | Plan::WithoutStore => config.with_journal_plugin(missing_plugin()),
    | Plan::Restart | Plan::Stored | Plan::Replay { .. } => config,
  };
  EventSourcedEffector::behavior(config, move |ctx, _, effector| {
    notes.with(|journal| journal.effector = Some(effector.clone()));
    let values = notes.clone();
    Ok(Orders::behavior(ctx, &notes, &adapter, move |ctx, order| {
      let Order::Write(Write { takes_snapshot, .. }) = order else {
        return effector.persist_event(ctx, Event::Plain, |_, _| Ok(Behaviors::same()));
      };
      let event = || Event::Holding { held: values.value(Owner::Write), takes_snapshot };
      let (callback, notes) = (values.value(Owner::Write), values.clone());
      effector.persist_events(ctx, vec![event(), event()], move |_, _| Ok(go_on(&notes, callback)))
    }))
  })
}

fn state_sourced(notes: &Notes, plan: Plan, adapter: &Adapter, store: &HeldStore) -> Behavior<Order> {
  let (signals, adapter) = (notes.clone(), Arc::clone(adapter));
  let mut config = StateSourcedEffectorConfig::new(ORDERS, plan.initial(notes), plan.adapter(notes))
    .with_signal_handler(move |_, signal| {
      Ok(if let StateEffectorSignal::Actor(signal) = signal { signals.signal(signal) } else { true })
    });
  let notes = notes.clone();
  config = match plan {
    | Plan::WithoutStore => config.with_durable_state_store_plugin_id(missing_plugin()),
    | Plan::Restart | Plan::BackOff | Plan::Stored | Plan::Replay { .. } => config.in_store("test.state", store),
  };
  if plan == Plan::BackOff {
    config = config.with_on_persist_failure(SupervisorStrategy::restart_with_backoff(NEVER, NEVER, 0.0));
  }
  StateSourcedEffector::behavior(config, move |ctx, _, effector| {
    let values = notes.clone();
    Ok(Orders::behavior(ctx, &notes, &adapter, move |ctx, order| {
      if matches!(order, Order::Prepare) {
        let state = Tally(Some(values.value(Owner::State)));
        return effector.persist_state(ctx, state, |_, _| Ok(Behaviors::same()));
      }
      let (callback, notes) = (values.value(Owner::Write), values.clone());
      if matches!(order, Order::Write(Write { deletes: true, .. })) {
        values.with(|journal| journal.deletes = true);
        let next = effector.delete_state(ctx, move |_| Ok(go_on(&notes, callback)));
        values.with(|journal| journal.deletes = false);
        return next;
      }
      let state = Tally(Some(values.value(Owner::State)));
      effector.persist_state(ctx, state, move |_, _| Ok(go_on(&notes, callback)))
    }))
  })
}

/// Puts one event into `journal`.
fn store_event(journal: &HeldJournal) {
  let record = JournalRecord {
    persistence_id: ORDERS.into(),
    sequence_nr: 1,
    payload: b"event".to_vec(),
    serializer_id: TEXT,
    manifest: "".into(),
    adapter_manifest: "".into(),
    writer_uuid: "an earlier writer".into(),
    timestamp_millis: 0,
    tags: Vec::new(),
    deleted: false,
  };
  let batch = JournalWriteBatch::new(ORDERS.into(), vec![record]).expect("one persistence ID");
  let write = journal.write_messages(vec![batch]);
  journal.answer(Answer::Accept);
  assert_eq!(now(write), Ok(vec![Ok(())]));
}

/// What the test asks of the parent of the aggregate.
enum Ask {
  Start(Box<dyn FnOnce() -> Behavior<Order> + Send>),
  Stop,
  Ping,
}

/// Starts and watches the aggregate, stops it, and answers a ping.
fn parent(notes: Notes, started: Arc<Mutex<Option<ActorRef<Order>>>>) -> Behavior<Ask> {
  let ends = notes.clone();
  Behaviors::receive_with_signal(
    move |ctx: &mut dyn ActorContext<Ask>, ask| {
      match ask {
        | Ask::Start(aggregate) => {
          let child = ctx.spawn(aggregate(), "aggregate");
          ctx.watch(&child);
          *started.lock().expect("child") = Some(child);
        },
        | Ask::Stop => {
          if let Some(child) = &*started.lock().expect("child") {
            ctx.stop(child);
          }
        },
        | Ask::Ping => notes.with(|journal| journal.answers += 1),
      }
      Behaviors::same()
    },
    move |_, signal| {
      if matches!(signal, Signal::Terminated(_) | Signal::ChildFailed(..)) {
        ends.with(|journal| journal.parent_told += 1);
      }
      Behaviors::same()
    },
  )
}

/// Another actor that watches the aggregate.
fn watcher(notes: Notes) -> Behavior<ActorRef<Order>> {
  Behaviors::receive_with_signal(
    move |ctx: &mut dyn ActorContext<ActorRef<Order>>, watched| {
      ctx.watch(&watched);
      Behaviors::same()
    },
    move |_, signal| {
      if matches!(signal, Signal::Terminated(_)) {
        notes.with(|journal| journal.watcher_told += 1);
      }
      Behaviors::same()
    },
  )
}

/// The write that owns values.
#[derive(Clone, Copy, Default)]
pub(super) struct Write {
  /// A snapshot follows the write. Only an event-sourced aggregate takes one.
  pub(super) takes_snapshot: bool,
  /// Two unstashes hand out their only message before the write.
  pub(super) uses_unstashes: bool,
  /// The write deletes the state. Only a state-sourced aggregate does so.
  pub(super) deletes: bool,
}

/// A system with an aggregate, its parent and another watcher.
pub(super) struct Stage {
  kit: TestKit,
  journal: HeldJournal,
  snapshots: HeldSnapshots,
  store: HeldStore,
  kind: Kind,
  aggregate: ActorRef<Order>,
  parent: ActorRef<Ask>,
  adapter: Adapter,
  pub(super) notes: Notes,
}

impl Stage {
  /// Starts an aggregate, whose first question to the store stays open. After a failure of the store
  /// it waits with its commands for ever when it `keeps_commands`, and restarts without them otherwise.
  pub(super) fn new(kind: Kind, keeps_commands: bool) -> Self {
    Self::start(kind, if keeps_commands { Plan::BackOff } else { Plan::Restart })
  }

  /// Starts an aggregate whose state is in the store already, which waits for [`Self::load`].
  pub(super) fn stored(kind: Kind) -> Self {
    Self::start(kind, Plan::Stored)
  }

  /// Starts an event-sourced aggregate with an event in its journal, which waits for [`Self::replay`]. The
  /// event adapter makes `events` events of it, which the event handler `refuses` or takes.
  pub(super) fn with_stored_events(events: usize, refuses: bool) -> Self {
    Self::start(Kind::EventSourced, Plan::Replay { events, refuses })
  }

  /// Starts an aggregate whose store does not exist, and whose initial state panics as it is dropped.
  pub(super) fn without_store(kind: Kind) -> Self {
    Self::start(kind, Plan::WithoutStore)
  }

  fn start(kind: Kind, plan: Plan) -> Self {
    let (journal, snapshots) = (HeldJournal::default(), HeldSnapshots::default());
    let (store, notes) = (HeldStore::default(), Notes::default());
    if plan == Plan::WithoutStore {
      notes.arm_states();
    }
    if plan == Plan::Stored {
      snapshots.store(ORDERS, b"state", TEXT);
      store.write(DurableStateRecord {
        persistence_id: ORDERS.to_owned(),
        revision: 1,
        payload: b"state".to_vec(),
        serializer_id: TEXT,
        manifest: String::new(),
        tag: String::new(),
        timestamp_millis: 0,
      });
    }
    if matches!(plan, Plan::Replay { .. }) {
      store_event(&journal);
    }
    let kept = snapshots.clone();
    let plugin = PluginSettings::new(move |_, _| {
      let kept = kept.clone();
      Ok(SnapshotStore::props(move || kept.clone()))
    });
    let setup =
      persistence_setup(&journal).with_plugin(SNAPSHOT_STORE, plugin).with_default_snapshot_store(SNAPSHOT_STORE);
    let kit = test_kit_with_setup("LeftoverDrop", ActorSystemSetup::empty().with_setup(setup));
    notes.listen(kit.system().classic());
    let child = Arc::new(Mutex::new(None));
    let parent = kit.spawn(parent(notes.clone(), Arc::clone(&child)));
    let adapter = Adapter::default();
    let (its_notes, its_store, its_adapter) = (notes.clone(), store.clone(), Arc::clone(&adapter));
    parent.tell(Ask::Start(Box::new(move || {
      let aggregate = match kind {
        | Kind::EventSourced => event_sourced(&its_notes, plan, &its_adapter),
        | Kind::StateSourced => state_sourced(&its_notes, plan, &its_adapter, &its_store),
      };
      if plan == Plan::WithoutStore {
        // A restart would fail in the same way, again and again.
        return aggregate;
      }
      Behaviors::supervise(aggregate).on_failure_any(SupervisorStrategy::restart())
    })));
    run_until_idle(&kit);
    let aggregate = child.lock().expect("child").clone().expect("the parent has started the aggregate");
    kit.spawn(watcher(notes.clone())).tell(aggregate.clone());
    run_until_idle(&kit);
    Self { kit, journal, snapshots, store, kind, aggregate, parent, adapter, notes }
  }

  fn send(&self, order: Order) {
    self.aggregate.tell(order);
    run_until_idle(&self.kit);
  }

  /// Sends a command that owns a value. It waits while a call of the store is open.
  pub(super) fn keep_command(&self) {
    assert!(self.waits_for_store(), "a command only waits behind an open call");
    self.send(Order::Keep(Arc::new(self.notes.value(Owner::Command))));
  }

  /// Sends a command whose handler fails as soon as its turn comes.
  pub(super) fn crash_later(&self) {
    assert!(self.waits_for_store(), "a command only waits behind an open call");
    self.send(Order::Crash);
  }

  /// Lets the aggregate recover and start a write that owns values. The confirmed state owns one too.
  pub(super) fn begin_write(&self, write: Write) {
    self.succeed();
    if write.uses_unstashes {
      self.send(Order::Unstash);
    }
    self.send(Order::Prepare);
    self.succeed();
    self.send(Order::Write(write));
    assert!(self.waits_for_store(), "the write is open");
  }

  /// Lets the message adapter of the aggregate fail during a write, and the aggregate do `reaction`.
  fn fail_adapter(&self, reaction: Reaction) {
    assert!(self.waits_for_store(), "the write is open");
    self.notes.with(|journal| journal.reaction = reaction);
    let adapter = self.adapter.lock().expect("adapter").clone().expect("the aggregate has registered an adapter");
    adapter.tell(Alien);
    run_until_idle(&self.kit);
  }

  /// Lets the aggregate ask for two unstashes during a write. It handles the signal for which it does so,
  /// or leaves it unhandled.
  pub(super) fn ask_for_unstashes(&self, is_handled: bool) {
    self.fail_adapter(if is_handled { Reaction::KeepUnstashes } else { Reaction::LeaveUnstashes });
  }

  /// Lets the aggregate ask for a second write during the open one. The state that it gives goes at once,
  /// which panics.
  pub(super) fn write_again(&self) {
    self.notes.arm_states();
    self.fail_adapter(Reaction::WriteAgain);
  }

  /// Lets the aggregate recover, ask for two unstashes and stop itself.
  pub(super) fn quit(&self, clears_stash: bool) {
    self.succeed();
    self.send(Order::Quit { clears_stash });
  }

  /// Lets the store confirm the open write. The aggregate drops the state before it, which panics.
  pub(super) fn confirm_write(&self) {
    self.notes.arm_states();
    self.succeed();
  }

  /// Confirms the open write while the test reads the state before it. So the end of the read drops
  /// that state, which panics.
  pub(super) fn confirm_write_during_a_read(&self) {
    let effector = self.notes.with(|journal| journal.effector.clone()).expect("the aggregate has recovered");
    let read = panic::catch_unwind(AssertUnwindSafe(|| effector.with_state(|_| self.confirm_write())));
    if read.is_ok_and(|answer| answer.is_ok()) {
      self.notes.with(|journal| journal.answered_reads += 1);
    }
  }

  /// Lets the open snapshot succeed.
  pub(super) fn save_snapshot(&self) {
    assert!(self.asks_snapshot(), "a snapshot is open");
    self.snapshots.answer();
    run_until_idle(&self.kit);
  }

  /// Lets the store give the stored state. The aggregate drops its initial state, which panics.
  pub(super) fn load(&self) {
    self.notes.arm_states();
    if self.kind == Kind::EventSourced {
      self.snapshots.answer();
      run_until_idle(&self.kit);
    }
    self.succeed();
  }

  /// Lets the journal give its event. Each event that the adapter makes of it panics as it is dropped.
  pub(super) fn replay(&self) {
    self.notes.arm_replayed_events();
    self.succeed();
  }

  /// Lets the user's code fail after it has made the state for a write, and lets each state panic as
  /// it is dropped.
  pub(super) fn refuse_write(&self) {
    self.succeed();
    self.notes.arm_states();
    self.notes.with(|journal| journal.refuses_writes = true);
    self.send(Order::Prepare);
  }

  /// Whether the aggregate waits for its snapshot to be saved.
  pub(super) fn asks_snapshot(&self) -> bool {
    self.snapshots.is_saving()
  }

  pub(super) fn waits_for_store(&self) -> bool {
    match self.kind {
      | Kind::EventSourced => self.journal.is_waiting() || self.snapshots.is_loading(),
      | Kind::StateSourced => self.store.open_request().is_some(),
    }
  }

  /// Lets the open call of the store succeed.
  pub(super) fn succeed(&self) {
    match self.kind {
      | Kind::EventSourced => self.journal.answer(Answer::Accept),
      | Kind::StateSourced => self.store.answer(),
    }
    run_until_idle(&self.kit);
  }

  /// Lets the open call of the store fail.
  pub(super) fn fail(&self) {
    match self.kind {
      | Kind::EventSourced => self.journal.answer(Answer::Fail),
      | Kind::StateSourced => self.store.fail(),
    }
    run_until_idle(&self.kit);
  }

  /// Lets the parent stop the aggregate.
  pub(super) fn stop(&self) {
    self.parent.tell(Ask::Stop);
    run_until_idle(&self.kit);
  }

  /// How many `Error`s tell of the drop of a value.
  pub(super) fn errors(&self) -> usize {
    self.notes.with(|journal| journal.errors)
  }

  /// How many `Error`s name the failure of the event handler.
  pub(super) fn handler_errors(&self) -> usize {
    self.notes.with(|journal| journal.handler_errors)
  }

  /// How often the callback of a write ran.
  pub(super) fn continued(&self) -> usize {
    self.notes.with(|journal| journal.continued)
  }

  /// How many commands with a value got to their handler.
  pub(super) fn handled(&self) -> usize {
    self.notes.with(|journal| journal.handled)
  }

  /// How many readers of the state got their answer.
  pub(super) fn answered_reads(&self) -> usize {
    self.notes.with(|journal| journal.answered_reads)
  }

  pub(super) fn pre_restarts(&self) -> usize {
    self.notes.with(|journal| journal.pre_restarts)
  }

  pub(super) fn post_stops(&self) -> usize {
    self.notes.with(|journal| journal.post_stops)
  }

  pub(super) fn parent_told(&self) -> usize {
    self.notes.with(|journal| journal.parent_told)
  }

  pub(super) fn watcher_told(&self) -> usize {
    self.notes.with(|journal| journal.watcher_told)
  }

  /// Whether another actor of the system still answers.
  pub(super) fn others_run(&self) -> bool {
    let before = self.notes.with(|journal| journal.answers);
    self.parent.tell(Ask::Ping);
    run_until_idle(&self.kit);
    self.notes.with(|journal| journal.answers) == before + 1
  }
}
