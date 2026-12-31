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

//! A persistent aggregate whose configuration owns a value of the user in every closure and every
//! adapter, and the `Drop` of each value panics (#3949). The test drives the system on its own thread.

use std::any::Any;
use std::sync::{Arc, Mutex};

use fraktor_actor_kernel::kernel::actor::logging::{EventSink, LogEvent, LogLevel};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_typed_kernel::actor_ref::ActorRef;
use fraktor_actor_typed_kernel::behavior::{Behavior, Behaviors, Signal, SupervisorStrategy};
use fraktor_actor_typed_kernel::context::ActorContext;
use fraktor_persistence_kernel::extension::DurableStateStoreSettings;
use fraktor_persistence_port::PersistencePluginId;
use fraktor_persistence_typed_kernel::behavior::{Effect as EventEffect, EventSourcedBehavior};
use fraktor_persistence_typed_kernel::durable_state::{DurableStateBehavior, Effect as StateEffect};
use fraktor_persistence_typed_kernel::signal::EffectorSignal;
use fraktor_persistence_typed_kernel::state::{StateEffectorSignal, StateSourcedEffector, StateSourcedEffectorConfig};
use fraktor_persistence_typed_kernel::{
  EventAdapter, EventSourcedEffector, EventSourcedEffectorConfig, SnapshotAdapter,
};
use serde::{Deserialize, Serialize};

use crate::effector::{persistence_setup, run_until_idle, test_kit_with_setup, Answer, HeldJournal, TestKit};
use crate::state_sourced_effector::HeldStore;

/// What the user gave to an aggregate.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Part {
  InitialState,
  EventHandler,
  EventAdapter,
  SnapshotAdapter,
  Tagger,
  SnapshotPredicate,
  SignalHandler,
  Clock,
  StoreFactory,
  /// The function that makes the behavior after the recovery, or the command handler.
  Commands,
}

/// How the user describes the aggregate.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(tag = "tag")]
pub(super) enum Kind {
  EventEffector,
  StateEffector,
  EventBehavior,
  StateBehavior,
}

impl Kind {
  const fn stores_events(self) -> bool {
    matches!(self, Self::EventEffector | Self::EventBehavior)
  }

  /// The parts of an aggregate of this kind, each of which owns a value.
  pub(super) const fn parts(self) -> &'static [Part] {
    if self.stores_events() {
      &[
        Part::InitialState,
        Part::EventHandler,
        Part::EventAdapter,
        Part::SnapshotAdapter,
        Part::Tagger,
        Part::SnapshotPredicate,
        Part::SignalHandler,
        Part::Clock,
        Part::Commands,
      ]
    } else {
      &[Part::InitialState, Part::SnapshotAdapter, Part::StoreFactory, Part::SignalHandler, Part::Clock, Part::Commands]
    }
  }
}

/// What the drops, the signals and the watchers have told.
#[derive(Default)]
struct Journal {
  /// The parts whose drops panic from now on.
  armed: Vec<Part>,
  dropped: Vec<Part>,
  errors: usize,
  pre_restarts: usize,
  post_stops: usize,
  parent_told: usize,
  watcher_told: usize,
  answers: usize,
}

#[derive(Clone, Default)]
pub(super) struct Notes(Arc<Mutex<Journal>>);

impl Notes {
  fn with<R>(&self, body: impl FnOnce(&mut Journal) -> R) -> R {
    body(&mut self.0.lock().expect("no panic holds the journal"))
  }

  /// Lets the drop of the value of each of `parts` panic from now on.
  pub(super) fn arm(&self, parts: &[Part]) {
    self.with(|journal| journal.armed = parts.to_vec());
  }

  pub(super) fn dropped(&self) -> Vec<Part> {
    self.with(|journal| journal.dropped.clone())
  }

  fn held(&self, part: Part) -> Held {
    Held { part, notes: self.clone() }
  }

  fn signal(&self, signal: &Signal) {
    self.with(|journal| match signal {
      | Signal::PreRestart => journal.pre_restarts += 1,
      | Signal::PostStop => journal.post_stops += 1,
      | _ => {},
    });
  }
}

impl EventSink for Notes {
  fn publish(&self, event: &dyn LogEvent) {
    if event.level() == LogLevel::Error && event.message().is_some_and(|text| text.contains("panics (expected)")) {
      self.with(|journal| journal.errors += 1);
    }
  }

  fn as_any(&self) -> &(dyn Any + Send + Sync) {
    self
  }
}

/// A value of the user, whose drop panics once its part is armed.
struct Held {
  part: Part,
  notes: Notes,
}

/// Captures the value in the closure that calls this.
const fn hold(_: &Held) {}

impl Drop for Held {
  fn drop(&mut self) {
    let panics = self.notes.with(|journal| {
      journal.dropped.push(self.part);
      journal.armed.contains(&self.part)
    });
    assert!(!panics, "the drop of the value in {:?} panics (expected)", self.part);
  }
}

struct Text(#[expect(dead_code, reason = "the value is only kept until the adapter goes")] Held);

impl EventAdapter<u32> for Text {
  fn adapt_to_journal(&self, event: &u32) -> Message {
    Message::new(event.to_string())
  }

  fn manifest(&self, _: &u32) -> String {
    String::new()
  }

  fn adapt_from_journal(&self, _: &Message, _: &str) -> Result<Vec<u32>, ActorError> {
    Ok(Vec::new())
  }
}

impl SnapshotAdapter<u32> for Text {
  fn adapt_to_journal(&self, state: &u32) -> Message {
    Message::new(state.to_string())
  }

  fn adapt_from_journal(&self, _: &Message) -> Result<u32, ActorError> {
    Ok(0)
  }
}

struct Plain;

impl EventAdapter<u32> for Plain {
  fn adapt_to_journal(&self, event: &u32) -> Message {
    Message::new(event.to_string())
  }

  fn manifest(&self, _: &u32) -> String {
    String::new()
  }

  fn adapt_from_journal(&self, _: &Message, _: &str) -> Result<Vec<u32>, ActorError> {
    Ok(Vec::new())
  }
}

impl SnapshotAdapter<u32> for Plain {
  fn adapt_to_journal(&self, state: &u32) -> Message {
    Message::new(state.to_string())
  }

  fn adapt_from_journal(&self, _: &Message) -> Result<u32, ActorError> {
    Ok(0)
  }
}

/// Gives each part of a description that can be set again one without a value.
pub(super) fn with_other_parts(
  events: EventSourcedBehavior<Crash, u32, u32>,
  states: DurableStateBehavior<Crash, u32>,
) -> (EventSourcedBehavior<Crash, u32, u32>, DurableStateBehavior<Crash, u32>) {
  let events = events.event_adapter(Plain).snapshot_adapter(Plain).receive_signal(|_, _, _| Ok(false));
  let states = states.snapshot_adapter(Plain).receive_signal(|_, _, _| Ok(false));
  (events, states)
}

pub(super) fn event_config(notes: &Notes) -> EventSourcedEffectorConfig<u32, u32> {
  let [initial, apply, tagger, predicate, signals, clock] =
    [Part::InitialState, Part::EventHandler, Part::Tagger, Part::SnapshotPredicate, Part::SignalHandler, Part::Clock]
      .map(|part| notes.held(part));
  let initial_state = move || {
    hold(&initial);
    0
  };
  let apply_event = move |state: u32, event: &u32| {
    hold(&apply);
    state + event
  };
  let adapter = Text(notes.held(Part::EventAdapter));
  EventSourcedEffectorConfig::new("orders", initial_state, apply_event, adapter)
    .with_snapshot_adapter(Text(notes.held(Part::SnapshotAdapter)))
    .with_tagger(move |_| {
      hold(&tagger);
      Vec::new()
    })
    .with_snapshot_when(move |_, _, _| {
      hold(&predicate);
      false
    })
    .with_signal_handler(move |_, signal| {
      if let EffectorSignal::Actor(signal) = signal {
        signals.notes.signal(signal);
      }
      Ok(true)
    })
    .with_clock(move || {
      hold(&clock);
      0
    })
}

pub(super) fn state_config(notes: &Notes, store: &HeldStore) -> StateSourcedEffectorConfig<u32> {
  let [initial, factory, signals, clock] =
    [Part::InitialState, Part::StoreFactory, Part::SignalHandler, Part::Clock].map(|part| notes.held(part));
  let initial_state = move || {
    hold(&initial);
    0
  };
  let store = store.clone();
  let settings = DurableStateStoreSettings::new(move |_, _| {
    hold(&factory);
    Ok(store.clone())
  });
  StateSourcedEffectorConfig::new("orders", initial_state, Text(notes.held(Part::SnapshotAdapter)))
    .with_durable_state_store_plugin_id(PersistencePluginId::new("test.state").expect("a plugin ID"))
    .with_durable_state_store_plugin_config(settings)
    .with_signal_handler(move |_, signal| {
      if let StateEffectorSignal::Actor(signal) = signal {
        signals.notes.signal(signal);
      }
      Ok(true)
    })
    .with_clock(move || {
      hold(&clock);
      0
    })
}

/// A command whose handler fails.
#[derive(Clone)]
pub(super) struct Crash;

pub(super) fn event_behavior(notes: &Notes) -> EventSourcedBehavior<Crash, u32, u32> {
  let commands = notes.held(Part::Commands);
  EventSourcedBehavior::from_config(event_config(notes), move |_, _: &Crash, _| -> EventEffect<u32, u32> {
    hold(&commands);
    panic!("the command handler fails")
  })
}

pub(super) fn state_behavior(notes: &Notes, store: &HeldStore) -> DurableStateBehavior<Crash, u32> {
  let commands = notes.held(Part::Commands);
  DurableStateBehavior::from_config(state_config(notes, store), move |_, _: &Crash, _| -> StateEffect<u32> {
    hold(&commands);
    panic!("the command handler fails")
  })
}

/// Makes an event sourced configuration with a blank ID, which panics.
pub(super) fn blank_event_config(notes: &Notes) -> EventSourcedEffectorConfig<u32, u32> {
  let (initial, apply) = (notes.held(Part::InitialState), notes.held(Part::EventHandler));
  let initial_state = move || {
    hold(&initial);
    0
  };
  let apply_event = move |state: u32, _: &u32| {
    hold(&apply);
    state
  };
  EventSourcedEffectorConfig::new(" ", initial_state, apply_event, Text(notes.held(Part::EventAdapter)))
}

/// Makes a state sourced configuration with a blank ID, which panics.
pub(super) fn blank_state_config(notes: &Notes) -> StateSourcedEffectorConfig<u32> {
  let initial = notes.held(Part::InitialState);
  let initial_state = move || {
    hold(&initial);
    0
  };
  StateSourcedEffectorConfig::new(" ", initial_state, Text(notes.held(Part::SnapshotAdapter)))
}

/// Describes an event sourced behavior with a blank ID, which panics.
pub(super) fn blank_event_behavior(notes: &Notes) -> EventSourcedBehavior<Crash, u32, u32> {
  let (commands, apply) = (notes.held(Part::Commands), notes.held(Part::EventHandler));
  let handler = move |_: &u32, _: &Crash| {
    hold(&commands);
    EventEffect::none().into()
  };
  EventSourcedBehavior::new::<EventEffect<u32, u32>>(" ", 0, handler, move |state, _| {
    hold(&apply);
    state
  })
}

/// Describes a durable state behavior with a blank ID, which panics.
pub(super) fn blank_state_behavior(notes: &Notes) -> DurableStateBehavior<Crash, u32> {
  let commands = notes.held(Part::Commands);
  DurableStateBehavior::new::<StateEffect<u32>>(" ", 0, move |_, _| {
    hold(&commands);
    StateEffect::none().into()
  })
}

/// Gives each part of `config` that can be set again a function or an adapter without a value.
pub(super) fn with_other_event_parts(
  config: EventSourcedEffectorConfig<u32, u32>,
) -> EventSourcedEffectorConfig<u32, u32> {
  config
    .with_snapshot_adapter(Plain)
    .with_tagger_for_state(|_, _| Vec::new())
    .with_snapshot_when(|_, _, _| false)
    .with_signal_handler(|_, _| Ok(false))
    .with_clock(|| 1)
}

/// The same for a state sourced configuration.
pub(super) fn with_other_state_parts(config: StateSourcedEffectorConfig<u32>) -> StateSourcedEffectorConfig<u32> {
  let settings = DurableStateStoreSettings::new(|_, _| Ok(HeldStore::default()));
  config.with_durable_state_store_plugin_config(settings).with_signal_handler(|_, _| Ok(false)).with_clock(|| 1)
}

fn failing() -> Behavior<Crash> {
  Behaviors::try_receive(|_, Crash| Err(ActorError::message("the command handler fails")))
}

fn aggregate(kind: Kind, notes: &Notes, store: &HeldStore) -> Behavior<Crash> {
  let commands = notes.clone();
  match kind {
    | Kind::EventEffector => {
      let commands = commands.held(Part::Commands);
      EventSourcedEffector::behavior(event_config(notes), move |_, _, _| {
        hold(&commands);
        Ok(failing())
      })
    },
    | Kind::StateEffector => {
      let commands = commands.held(Part::Commands);
      StateSourcedEffector::behavior(state_config(notes, store), move |_, _, _| {
        hold(&commands);
        Ok(failing())
      })
    },
    | Kind::EventBehavior => event_behavior(notes).into_behavior(),
    | Kind::StateBehavior => state_behavior(notes, store).into_behavior(),
  }
}

/// What the test asks of the parent of the aggregates.
enum Ask {
  Start(Behavior<Crash>),
  Stop,
  Ping,
}

type Children = Arc<Mutex<Vec<ActorRef<Crash>>>>;

/// Starts and watches aggregates, stops the one that it started last, and answers a ping.
fn parent(notes: Notes, children: Children) -> Behavior<Ask> {
  let ends = notes.clone();
  Behaviors::receive_with_signal(
    move |ctx: &mut dyn ActorContext<Ask>, ask| {
      match ask {
        | Ask::Start(aggregate) => {
          let child = ctx.spawn_anonymous(aggregate);
          ctx.watch(&child);
          children.lock().expect("children").push(child);
        },
        | Ask::Stop => {
          let child = children.lock().expect("children").pop().expect("an aggregate runs");
          ctx.stop(&child);
        },
        | Ask::Ping => notes.with(|journal| journal.answers += 1),
      }
      Behaviors::same()
    },
    move |_, signal| {
      if matches!(signal, Signal::Terminated(_)) {
        ends.with(|journal| journal.parent_told += 1);
      }
      Behaviors::same()
    },
  )
}

/// Another actor that watches the aggregates.
fn watcher(notes: Notes) -> Behavior<ActorRef<Crash>> {
  Behaviors::receive_with_signal(
    move |ctx: &mut dyn ActorContext<ActorRef<Crash>>, watched| {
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

/// A system, and the behavior of an aggregate that the test holds until it [`release`](Self::release)s it.
pub(super) struct Stage {
  kit: TestKit,
  journal: HeldJournal,
  store: HeldStore,
  kind: Kind,
  behavior: Option<Behavior<Crash>>,
  children: Children,
  parent: ActorRef<Ask>,
  watcher: ActorRef<ActorRef<Crash>>,
  pub(super) notes: Notes,
}

impl Stage {
  pub(super) fn new(kind: Kind) -> Self {
    let (journal, store, notes) = (HeldJournal::default(), HeldStore::default(), Notes::default());
    let kit = test_kit_with_setup("ClosureDrop", ActorSystemSetup::empty().with_setup(persistence_setup(&journal)));
    kit.system().classic().set_event_sink(Arc::new(notes.clone()));
    let children = Children::default();
    let parent = kit.spawn(parent(notes.clone(), Arc::clone(&children)));
    let watcher = kit.spawn(watcher(notes.clone()));
    let behavior = Behaviors::supervise(aggregate(kind, &notes, &store)).on_failure_any(SupervisorStrategy::restart());
    run_until_idle(&kit);
    Self { kit, journal, store, kind, behavior: Some(behavior), children, parent, watcher, notes }
  }

  pub(super) const fn kind(&self) -> Kind {
    self.kind
  }

  /// Starts an aggregate, which recovers and then waits for commands.
  pub(super) fn start(&self) {
    self.parent.tell(Ask::Start(self.behavior.clone().expect("the test still holds the behavior")));
    run_until_idle(&self.kit);
    let child = self.children.lock().expect("children").last().expect("the parent has started one").clone();
    self.watcher.tell(child);
    run_until_idle(&self.kit);
    self.recover();
  }

  fn recover(&self) {
    if self.kind.stores_events() {
      self.journal.answer(Answer::Accept);
    } else {
      self.store.answer();
    }
    run_until_idle(&self.kit);
  }

  /// Drops the behavior that the test holds.
  pub(super) fn release(&mut self) {
    drop(self.behavior.take());
    run_until_idle(&self.kit);
  }

  /// Lets the command handler of the last aggregate fail. It restarts and recovers.
  pub(super) fn fail(&self) {
    let child = self.children.lock().expect("children").last().expect("an aggregate runs").clone();
    child.tell(Crash);
    run_until_idle(&self.kit);
    self.recover();
  }

  /// Lets the parent stop the last aggregate.
  pub(super) fn stop(&self) {
    self.parent.tell(Ask::Stop);
    run_until_idle(&self.kit);
  }

  /// How many `Error`s tell of the drop of a value.
  pub(super) fn errors(&self) -> usize {
    self.notes.with(|journal| journal.errors)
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
