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

//! Actors, systems and an execution context that end while they keep values whose `Drop` panics
//! (#3899). The test drives all of them on its own thread.

use std::any::Any;
use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroUsize;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::dead_letter::{DeadLetterLogLimit, DeadLetterSettings};
use fraktor_actor_kernel::kernel::actor::fsm::{Fsm, FsmState};
use fraktor_actor_kernel::kernel::actor::logging::{EventSink, LogEvent, LogLevel};
use fraktor_actor_kernel::kernel::actor::scheduler::{FnSchedulerTask, TaskExecutor};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props, Terminated};
use fraktor_actor_kernel::kernel::execution_context::SerializedSuspendableExecutionContext;
use fraktor_actor_kernel::kernel::executor::ShardBoundary;
use fraktor_actor_kernel::kernel::message::Message;
use serde::Deserialize;

use super::NoCatcherBoundary;

/// The delay of a task that never runs.
const NEVER: Duration = Duration::from_secs(3600);

/// Where two values wait. Each place has an owner of its own, whose end drops them.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(tag = "tag")]
pub enum Place {
  /// The mailbox of an actor.
  Mailbox,
  /// The mailbox of an actor that logs.
  LoggerMailbox,
  /// The stash of an actor whose mailbox has no room for it.
  Stash,
  /// The replies that an actor sends behind its end.
  Replies,
  /// The messages that an actor registered for the ends of others.
  Watches,
  /// The replies of a state machine that stops.
  Answers,
  /// The scheduler of a system.
  Tasks,
  /// The callbacks of a system for the ends of its actors.
  ActorCallbacks,
  /// The callbacks of a system for its own end.
  SystemCallbacks,
  /// The callbacks for the end of a system that catches no failure.
  UncaughtCallbacks,
  /// The actors of a system that its user drops.
  Actors,
  /// A suspended execution context.
  Context,
}

impl Place {
  const fn is_in_an_actor(self) -> bool {
    matches!(self, Self::Mailbox | Self::LoggerMailbox | Self::Stash | Self::Replies | Self::Watches | Self::Answers)
  }

  /// Where a system of its own runs that keeps values in this place. Without a failure catcher
  /// the panic of one value unwinds through what keeps the other one.
  fn boundary(self) -> Arc<dyn ShardBoundary> {
    match self {
      | Self::Actors | Self::UncaughtCallbacks => Arc::new(NoCatcherBoundary::new()),
      | _ => Arc::new(ChannelBoundary::new()),
    }
  }
}

#[derive(Default)]
struct Journal {
  dropped: BTreeMap<Place, usize>,
  errors: usize,
  caller_panics: usize,
  told: BTreeSet<Place>,
  machines: usize,
  callbacks_run: usize,
  pongs: usize,
}

/// What the drops, the logs and the owners have told.
#[derive(Clone, Default)]
struct Notes(Arc<Mutex<Journal>>);

impl Notes {
  fn with<R>(&self, body: impl FnOnce(&mut Journal) -> R) -> R {
    body(&mut self.0.lock().expect("no panic holds the journal"))
  }

  /// Two values, so that the second one panics while the first one unwinds.
  fn values(&self, place: Place) -> [Held; 2] {
    [(); 2].map(|()| Held { place, notes: self.clone() })
  }

  /// Runs `body`, and counts a panic that reaches the test.
  fn called(&self, body: impl FnOnce()) {
    if catch_unwind(AssertUnwindSafe(body)).is_err() {
      self.with(|journal| journal.caller_panics += 1);
    }
  }
}

impl EventSink for Notes {
  fn publish(&self, event: &dyn LogEvent) {
    if event.level() == LogLevel::Error {
      self.with(|journal| journal.errors += 1);
    }
  }

  fn as_any(&self) -> &(dyn Any + Send + Sync) {
    self
  }
}

/// A value of the user. Its drop panics, whoever drops it.
struct Held {
  place: Place,
  notes: Notes,
}

impl Drop for Held {
  fn drop(&mut self) {
    self.notes.with(|journal| *journal.dropped.entry(self.place).or_default() += 1);
    panic!("the drop of a value of {:?} panics (expected)", self.place);
  }
}

/// What the parent passes on to an owner, or answers itself.
#[derive(Clone, Copy)]
pub enum Order {
  /// Lets the owner of a place get two values.
  Hold(Place),
  /// Ends the owner of a place.
  End(Place),
  /// Lets the state machine answer and stay as it is.
  Answer,
  /// Shows that the parent still runs.
  Ping,
}

/// Takes up the room of a mailbox.
struct Filler;

struct Idle;

impl Actor for Idle {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

/// An actor that keeps two values in one place until it ends.
struct Owner(Notes);

impl Owner {
  fn props(place: Place, notes: &Notes) -> Props {
    let notes = notes.clone();
    if place == Place::Answers {
      return Props::with_context(move |context| Machine::new(context, notes.clone()));
    }
    let props = Props::new(move || Self(notes.clone()));
    match place {
      | Place::Stash => props.with_mailbox("bounded-capacity:2"),
      | Place::LoggerMailbox => props.with_mailbox("pekko.actor.mailbox.logger-queue"),
      | _ => props,
    }
  }

  fn hold(&self, place: Place, context: &mut ActorContext<'_>) {
    let own = context.self_ref();
    match place {
      | Place::Stash => self.0.values(place).into_iter().for_each(|held| own.tell(held, own.no_sender())),
      | Place::Watches => {
        for held in self.0.values(place) {
          let watched = context.actor_of_anonymous(Props::new(|| Idle));
          context.watch_with_any(&watched, held).expect("it is a new watch");
        }
      },
      | _ => {},
    }
  }

  fn end(&self, place: Place, context: &mut ActorContext<'_>) {
    let own = context.self_ref();
    match place {
      | Place::Mailbox | Place::LoggerMailbox => {
        self.0.values(place).into_iter().for_each(|held| own.tell(held, own.no_sender()));
      },
      | Place::Stash => {
        (0..2).for_each(|_| own.tell(Filler, own.no_sender()));
        context.stop(&own);
        return context.unstash_all();
      },
      | Place::Replies => {
        for held in self.0.values(place) {
          context.stop_and_reply_after_termination(context.system().dead_letters(), held);
        }
      },
      | _ => {},
    }
    context.stop(&own);
  }
}

impl Actor for Owner {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<Held>() {
      context.stash()?;
      return Ok(());
    }
    match message.downcast_ref::<Order>() {
      | Some(Order::Hold(place)) => self.hold(*place, context),
      | Some(Order::End(place)) => self.end(*place, context),
      | _ => {},
    }
    Ok(())
  }
}

/// A state machine that answers with two values, as it stays or as it stops.
struct Machine {
  fsm: Fsm<(), ()>,
}

impl Machine {
  fn new(context: &ActorContext<'_>, notes: Notes) -> Self {
    notes.with(|journal| journal.machines += 1);
    let mut fsm = Fsm::new(context);
    fsm.start_with((), ());
    fsm.when((), move |_: &mut ActorContext<'_>, _: &_, event: &Message, _: &()| {
      let next = match event.downcast_ref::<Order>() {
        | Some(Order::Answer) => FsmState::stay(),
        | Some(Order::End(_)) => FsmState::stop(),
        | _ => return Ok(Some(FsmState::stay())),
      };
      Ok(Some(notes.values(Place::Answers).into_iter().fold(next, FsmState::replying)))
    });
    Self { fsm }
  }
}

impl Actor for Machine {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    self.fsm.receive(context, message)
  }

  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.fsm.pre_start(context)
  }
}

/// Starts and watches the owners, and passes their orders on. It answers a ping itself.
struct Parent {
  notes: Notes,
  /// Gets the replies of the state machine. It drops each as a part of its own call, so the panic
  /// is one of the reference itself and reaches the machine.
  taker: ActorRef,
  owners: BTreeMap<Place, ActorRef>,
}

impl Actor for Parent {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(terminated) = message.downcast_ref::<Terminated>() {
      let gone = self.owners.iter().find(|(_, owner)| *owner == terminated.target()).map(|(place, _)| *place);
      self.notes.with(|journal| journal.told.extend(gone));
      return Ok(());
    }
    let Some(order) = message.downcast_ref::<Order>().copied() else {
      return Ok(());
    };
    let place = match order {
      | Order::Hold(place) => {
        let owner = context.actor_of(Owner::props(place, &self.notes), &format!("{place:?}"))?;
        context.watch(&owner)?;
        self.owners.insert(place, owner);
        place
      },
      | Order::End(place) => place,
      | Order::Answer => Place::Answers,
      | Order::Ping => {
        self.notes.with(|journal| journal.pongs += 1);
        return Ok(());
      },
    };
    let owner = &self.owners[&place];
    owner.tell(order, self.taker.clone());
    Ok(())
  }
}

/// The listener for dead letters would take the values over, and drop each in a run of its own.
fn system_on(boundary: Arc<dyn ShardBoundary>, notes: &Notes) -> ActorSystem {
  let setup = ActorSystemSetup::empty().with_setup(DeadLetterSettings::new(DeadLetterLogLimit::Off, None));
  let system = ActorSystem::with_setup("LeftoverStage", boundary, setup);
  system.set_event_sink(Arc::new(notes.clone()));
  system
}

/// A system whose actors own values, and what owns values without an actor.
pub struct Stage {
  /// Starts the owners that are actors.
  pub parent: ActorRef,
  system: ActorSystem,
  notes: Notes,
  systems: BTreeMap<Place, ActorSystem>,
  context: Option<SerializedSuspendableExecutionContext>,
}

impl Stage {
  pub fn new() -> Self {
    let notes = Notes::default();
    let mut system = system_on(Arc::new(ChannelBoundary::new()), &notes);
    let journal = notes.clone();
    let taker = system.downgrade().function_ref("taker", |_, message| drop(message));
    let parent = system.actor_of(Props::new(move || Parent {
      notes: journal.clone(),
      taker: taker.clone(),
      owners: BTreeMap::new(),
    }));
    system.run_until_idle();
    Self { parent, system, notes, systems: BTreeMap::new(), context: None }
  }

  /// Lets the system handle what it has been sent.
  pub fn run(&mut self) {
    let system = &mut self.system;
    self.notes.called(|| {
      system.run_until_idle();
    });
  }

  fn order(&mut self, order: Order) {
    self.parent.tell(order, self.parent.no_sender());
    self.run();
  }

  /// Leaves two values in `place`.
  pub fn hold(&mut self, place: Place) {
    if place.is_in_an_actor() {
      return self.order(Order::Hold(place));
    }
    let values = self.notes.values(place).into_iter();
    if place == Place::Context {
      let context = SerializedSuspendableExecutionContext::new(NonZeroUsize::MIN, self.system.execution_context());
      context.suspend();
      values.for_each(|held| context.execute(Box::new(move || drop(held))).expect("it waits"));
      self.context = Some(context);
      return;
    }
    let mut system = system_on(place.boundary(), &self.notes);
    values.for_each(|held| Self::hand_over(&mut system, place, held, &self.notes));
    system.run_until_idle();
    self.systems.insert(place, system);
  }

  /// Gives `held` to `system`, which keeps it in `place`.
  fn hand_over(system: &mut ActorSystem, place: Place, held: Held, notes: &Notes) {
    match place {
      | Place::Tasks => {
        let task = FnSchedulerTask::new(move || {
          let _kept = &held;
        });
        system.scheduler().schedule_once(NEVER, Arc::new(task), system.execution_context()).expect("the system runs");
      },
      | Place::ActorCallbacks => system.downgrade().on_termination(move |_| {
        let _kept = &held;
      }),
      | Place::Actors => {
        let slot = Mutex::new(Some(held));
        system.actor_of(Props::new(move || Keeper { _held: slot.lock().expect("free").take().expect("one start") }));
      },
      | _ => {
        let notes = notes.clone();
        let callback = move || {
          notes.with(|journal| journal.callbacks_run += 1);
          drop(held);
        };
        system.register_on_termination(callback).expect("the system runs");
      },
    }
  }

  /// Lets the state machine answer with two values, and go on.
  pub fn answer(&mut self) {
    self.order(Order::Answer);
  }

  /// Ends the owner of the values in `place`.
  pub fn end(&mut self, place: Place) {
    if place.is_in_an_actor() {
      return self.order(Order::End(place));
    }
    if place == Place::Context {
      let context = self.context.take();
      self.notes.called(|| drop(context));
    } else {
      let mut system = self.systems.remove(&place).expect("the owner runs");
      if place != Place::Actors {
        self.notes.called(|| {
          system.terminate_and_run();
        });
        if !system.is_terminated() {
          return;
        }
      }
      self.notes.called(|| drop(system));
    }
    self.notes.with(|journal| journal.told.insert(place));
  }

  /// How many values of `place` are gone.
  pub fn dropped(&self, place: Place) -> usize {
    self.notes.with(|journal| journal.dropped.get(&place).copied().unwrap_or_default())
  }

  /// How many `Error`s the systems have published.
  pub fn errors(&self) -> usize {
    self.notes.with(|journal| journal.errors)
  }

  /// How many panics have reached the caller of a system or a context.
  pub fn caller_panics(&self) -> usize {
    self.notes.with(|journal| journal.caller_panics)
  }

  /// The places whose owner has come to its end, as its parent or its caller sees it.
  pub fn told(&self) -> BTreeSet<Place> {
    self.notes.with(|journal| journal.told.clone())
  }

  /// How many instances of the state machine there have been.
  pub fn machines(&self) -> usize {
    self.notes.with(|journal| journal.machines)
  }

  /// How many callbacks for the end of a system have run.
  pub fn callbacks_run(&self) -> usize {
    self.notes.with(|journal| journal.callbacks_run)
  }

  /// How many pings the parent has answered.
  pub fn pongs(&self) -> usize {
    self.notes.with(|journal| journal.pongs)
  }
}

impl Drop for Stage {
  /// Ends each owner that still runs on its own, so that no two of their panics meet.
  fn drop(&mut self) {
    let context = self.context.take();
    self.notes.called(|| drop(context));
    while let Some((_, system)) = self.systems.pop_first() {
      self.notes.called(|| drop(system));
    }
    let system = &mut self.system;
    self.notes.called(|| {
      system.terminate_and_run();
    });
  }
}

/// An actor that is a value whose drop panics.
struct Keeper {
  _held: Held,
}

impl Actor for Keeper {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}
