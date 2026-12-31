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

//! A persistent actor that ends while values wait in it whose `Drop` panics (#3933). The test drives
//! the system on its own thread.

use std::any::Any;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use fraktor_actor_kernel::kernel::actor::logging::{EventSink, LogEvent, LogLevel};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_typed_kernel::actor_ref::ActorRef;
use fraktor_actor_typed_kernel::behavior::{Behavior, Behaviors, Signal, SupervisorStrategy};
use fraktor_actor_typed_kernel::context::ActorContext;
use fraktor_persistence_typed_kernel::signal::EffectorSignal;
use fraktor_persistence_typed_kernel::state::{StateEffectorSignal, StateSourcedEffector, StateSourcedEffectorConfig};
use fraktor_persistence_typed_kernel::{
  EventAdapter, EventSourcedEffector, EventSourcedEffectorConfig, SnapshotAdapter,
};
use serde::{Deserialize, Serialize};

use crate::effector::{persistence_setup, run_until_idle, test_kit_with_setup, Answer, HeldJournal, TestKit};
use crate::state_sourced_effector::{HeldStore, InStore};

/// A backoff that never ends in a test.
const NEVER: Duration = Duration::from_secs(3600);

/// What a value of the user belongs to.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Owner {
  /// A command that waits for the store.
  Command,
  /// An event or the callback of the open write.
  Write,
  /// A state of the aggregate, before the open write or after it.
  State,
}

/// How the aggregate keeps its state.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(tag = "tag")]
pub(super) enum Kind {
  EventSourced,
  StateSourced,
}

/// What the drops, the signals and the watchers have told.
#[derive(Default)]
struct Journal {
  /// Whether a drop panics from now on.
  is_armed: bool,
  /// The owners of the values that are gone. The drops of states count from the arming on, because a
  /// write that succeeds before drops the state that it replaces.
  dropped: Vec<Owner>,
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

  pub(super) fn arm(&self) {
    self.with(|journal| journal.is_armed = true);
  }

  pub(super) fn dropped(&self, owner: Owner) -> usize {
    self.with(|journal| journal.dropped.iter().filter(|dropped| **dropped == owner).count())
  }

  pub(super) fn value(&self, owner: Owner) -> Held {
    Held { owner, notes: self.clone() }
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

/// A value of the user. Once the notes are armed its drop panics, whoever drops it.
pub(super) struct Held {
  owner: Owner,
  notes: Notes,
}

impl Drop for Held {
  fn drop(&mut self) {
    let panics = self.notes.with(|journal| {
      if journal.is_armed || self.owner != Owner::State {
        journal.dropped.push(self.owner);
      }
      journal.is_armed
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
  Holding(#[expect(dead_code, reason = "the value is only kept until the event goes")] Held),
}

enum Order {
  Keep(#[expect(dead_code, reason = "the value is only kept until the command goes")] Held),
  /// Writes without a value.
  Prepare,
  /// Writes, and leaves values in what the write holds.
  Write,
  /// Fails while other commands wait behind it.
  Crash,
}

struct AsText;

impl EventAdapter<Event> for AsText {
  fn adapt_to_journal(&self, _: &Event) -> Message {
    Message::new("event".to_owned())
  }

  fn manifest(&self, _: &Event) -> String {
    String::new()
  }

  fn adapt_from_journal(&self, _: &Message, _: &str) -> Result<Vec<Event>, ActorError> {
    Ok(vec![Event::Plain])
  }
}

impl SnapshotAdapter<Tally> for AsText {
  fn adapt_to_journal(&self, _: &Tally) -> Message {
    Message::new("state".to_owned())
  }

  fn adapt_from_journal(&self, _: &Message) -> Result<Tally, ActorError> {
    Ok(Tally(None))
  }
}

type Outcome = Result<Behavior<Order>, ActorError>;

fn event_sourced(notes: &Notes, keeps_commands: bool) -> Behavior<Order> {
  let (applied, signals, notes) = (notes.clone(), notes.clone(), notes.clone());
  let apply = move |state: Tally, _: &Event| Tally(state.0.or_else(|| Some(applied.value(Owner::State))));
  let mut config =
    EventSourcedEffectorConfig::new("orders", || Tally(None), apply, AsText).with_signal_handler(move |_, signal| {
      if let EffectorSignal::Actor(signal) = signal {
        signals.signal(signal);
      }
      Ok(true)
    });
  if keeps_commands {
    config = config.with_on_persist_failure(SupervisorStrategy::restart_with_backoff(NEVER, NEVER, 0.0));
  }
  EventSourcedEffector::behavior(config, move |_, _, effector| {
    let notes = notes.clone();
    Ok(Behaviors::try_receive(move |ctx: &mut dyn ActorContext<Order>, order| -> Outcome {
      match order {
        | Order::Keep(_) => Ok(Behaviors::same()),
        | Order::Crash => Err(ActorError::message("the handler fails")),
        | Order::Prepare => effector.persist_event(ctx, Event::Plain, |_, _| Ok(Behaviors::same())),
        | Order::Write => {
          let events = vec![Event::Holding(notes.value(Owner::Write)), Event::Holding(notes.value(Owner::Write))];
          let callback = notes.value(Owner::Write);
          effector.persist_events(ctx, events, move |_, _| {
            let _callback = &callback;
            Ok(Behaviors::same())
          })
        },
      }
    }))
  })
}

fn state_sourced(notes: &Notes, keeps_commands: bool, store: &HeldStore) -> Behavior<Order> {
  let (signals, notes) = (notes.clone(), notes.clone());
  let mut config = StateSourcedEffectorConfig::new("orders", || Tally(None), AsText)
    .in_store("test.state", store)
    .with_signal_handler(move |_, signal| {
      if let StateEffectorSignal::Actor(signal) = signal {
        signals.signal(signal);
      }
      Ok(true)
    });
  if keeps_commands {
    config = config.with_on_persist_failure(SupervisorStrategy::restart_with_backoff(NEVER, NEVER, 0.0));
  }
  StateSourcedEffector::behavior(config, move |_, _, effector| {
    let notes = notes.clone();
    Ok(Behaviors::try_receive(move |ctx: &mut dyn ActorContext<Order>, order| -> Outcome {
      let state = || Tally(Some(notes.value(Owner::State)));
      match order {
        | Order::Keep(_) => Ok(Behaviors::same()),
        | Order::Crash => Err(ActorError::message("the handler fails")),
        | Order::Prepare => effector.persist_state(ctx, state(), |_, _| Ok(Behaviors::same())),
        | Order::Write => {
          let callback = notes.value(Owner::Write);
          effector.persist_state(ctx, state(), move |_, _| {
            let _callback = &callback;
            Ok(Behaviors::same())
          })
        },
      }
    }))
  })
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
      if matches!(signal, Signal::Terminated(_)) {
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

/// A system with an aggregate, its parent and another watcher.
pub(super) struct Stage {
  kit: TestKit,
  journal: HeldJournal,
  store: HeldStore,
  kind: Kind,
  aggregate: ActorRef<Order>,
  parent: ActorRef<Ask>,
  pub(super) notes: Notes,
}

impl Stage {
  /// Starts an aggregate, whose first question to the store stays open. After a failure of the store
  /// it waits with its commands for ever when it `keeps_commands`, and restarts without them otherwise.
  pub(super) fn new(kind: Kind, keeps_commands: bool) -> Self {
    let (journal, store, notes) = (HeldJournal::default(), HeldStore::default(), Notes::default());
    let kit = test_kit_with_setup("LeftoverDrop", ActorSystemSetup::empty().with_setup(persistence_setup(&journal)));
    kit.system().classic().set_event_sink(Arc::new(notes.clone()));
    let child = Arc::new(Mutex::new(None));
    let parent = kit.spawn(parent(notes.clone(), Arc::clone(&child)));
    let (its_notes, its_store) = (notes.clone(), store.clone());
    parent.tell(Ask::Start(Box::new(move || {
      let aggregate = match kind {
        | Kind::EventSourced => event_sourced(&its_notes, keeps_commands),
        | Kind::StateSourced => state_sourced(&its_notes, keeps_commands, &its_store),
      };
      Behaviors::supervise(aggregate).on_failure_any(SupervisorStrategy::restart())
    })));
    run_until_idle(&kit);
    let aggregate = child.lock().expect("child").clone().expect("the parent has started the aggregate");
    kit.spawn(watcher(notes.clone())).tell(aggregate.clone());
    run_until_idle(&kit);
    Self { kit, journal, store, kind, aggregate, parent, notes }
  }

  fn send(&self, order: Order) {
    self.aggregate.tell(order);
    run_until_idle(&self.kit);
  }

  /// Sends a command that owns a value. It waits while a call of the store is open.
  pub(super) fn keep_command(&self) {
    assert!(self.waits_for_store(), "a command only waits behind an open call");
    self.send(Order::Keep(self.notes.value(Owner::Command)));
  }

  /// Sends a command whose handler fails as soon as its turn comes.
  pub(super) fn crash_later(&self) {
    assert!(self.waits_for_store(), "a command only waits behind an open call");
    self.send(Order::Crash);
  }

  /// Lets the aggregate recover and start a write that owns values. The confirmed state owns one too.
  pub(super) fn begin_write(&self) {
    self.succeed();
    self.send(Order::Prepare);
    self.succeed();
    self.send(Order::Write);
    assert!(self.waits_for_store(), "the write is open");
  }

  pub(super) fn waits_for_store(&self) -> bool {
    match self.kind {
      | Kind::EventSourced => self.journal.is_waiting(),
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
