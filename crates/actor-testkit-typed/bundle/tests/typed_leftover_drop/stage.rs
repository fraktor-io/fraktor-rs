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

//! A typed actor that ends while its mailbox, its stash, its message adapters and its timers
//! hold values whose `Drop` panics, and beside it the owners of other buffers (#3899). The test
//! drives the system on its own thread.

use std::any::Any;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use fraktor_actor_kernel::kernel::actor::dead_letter::{DeadLetterLogLimit, DeadLetterSettings, DeadLetterSuppression};
use fraktor_actor_kernel::kernel::actor::logging::{EventSink, LogEvent, LogLevel};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_typed_kernel::actor_ref::ActorRef;
use fraktor_actor_typed_kernel::behavior::{Behavior, Behaviors, Signal};
use fraktor_actor_typed_kernel::context::ActorContext;
use fraktor_actor_typed_kernel::eventstream::{DeadLetter, EventStream};
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;
use serde::Deserialize;

use super::owners::Owners;

/// The delay of a timer that never fires.
pub(super) const NEVER: Duration = Duration::from_secs(3600);

/// Where values wait. The target has the first four, and each other one has an owner of its own.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(tag = "tag")]
pub(super) enum Holder {
  Mailbox,
  Stash,
  Adapters,
  Timers,
  /// What a producer controller has sent and its consumer has not confirmed.
  Unconfirmed,
  /// What a consumer controller holds behind a delivery in flight.
  Undelivered,
  /// What a work pulling controller has given to a worker that has not confirmed it.
  Assigned,
  /// What a work pulling controller holds for want of a worker.
  Unassigned,
  /// What a work pulling controller waits for its durable queue to store.
  Storing,
  /// What a supervisor holds until the backoff is over.
  Backoff,
  /// What a new group router holds until it knows its routees.
  Group,
  /// The unstashes that wait in the scope of an effector.
  Effector,
  /// What a guardian holds back until its system has started.
  Guardian,
}

/// What the drops, the log and the parents have told.
#[derive(Default)]
struct Journal {
  dropped: BTreeMap<Holder, usize>,
  errors: usize,
  dead_letters: usize,
  post_stops: usize,
  parent_told: bool,
  told: BTreeSet<Holder>,
  answers: usize,
}

#[derive(Clone, Default)]
pub(super) struct Notes(Arc<Mutex<Journal>>);

impl Notes {
  fn with<R>(&self, body: impl FnOnce(&mut Journal) -> R) -> R {
    body(&mut self.0.lock().expect("no panic holds the journal"))
  }

  pub(super) fn dropped(&self, holder: Holder) -> usize {
    self.with(|journal| journal.dropped.get(&holder).copied().unwrap_or_default())
  }

  /// The parent of the owner of `holder` got `Terminated`.
  pub(super) fn tell_end_of(&self, holder: Holder) {
    self.with(|journal| journal.told.insert(holder));
  }

  /// Two values, so that the second one panics while the first one unwinds.
  pub(super) fn values(&self, holder: Holder) -> [Arc<Held>; 2] {
    [(); 2].map(|()| Arc::new(Held { holder, notes: self.clone() }))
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

/// A value of the user. Its drop panics, whoever drops it.
pub(super) struct Held {
  holder: Holder,
  notes: Notes,
}

impl Drop for Held {
  fn drop(&mut self) {
    self.notes.with(|journal| *journal.dropped.entry(self.holder).or_default() += 1);
    panic!("the drop of a value of {:?} panics (expected)", self.holder);
  }
}

/// A message that does not panic. Only its dead letters are counted.
struct Plain;

#[derive(Clone)]
pub(super) enum Order {
  Hold(Holder),
  #[expect(dead_code, reason = "the value is only kept until the message goes")]
  Keep(Arc<Held>),
  Ping,
  /// Clears the stash buffer.
  Clear,
  End,
  /// Lets the parent stop the target.
  StopTarget,
}

/// A dead letter hands its message to every listener, and would drop it in the run of one.
impl DeadLetterSuppression for Order {}

fn target(notes: Notes) -> Behavior<Order> {
  Behaviors::with_timers(move |timers| {
    let (notes, timers) = (notes.clone(), Arc::new(timers));
    Behaviors::with_stash(2, move |stash| {
      let (notes, timers) = (notes.clone(), Arc::clone(&timers));
      let (fills_mailbox, stopped) = (Mutex::new(false), notes.clone());
      let on_order = move |ctx: &mut dyn ActorContext<Order>, order| {
        match order {
          | Order::Hold(Holder::Mailbox) => *fills_mailbox.lock().unwrap() = true,
          | Order::Hold(Holder::Stash) => notes.values(Holder::Stash).into_iter().for_each(|value| {
            stash.stash(Order::Keep(value));
          }),
          | Order::Hold(Holder::Adapters) => {
            let [first, second] = notes.values(Holder::Adapters);
            ctx.message_adapter(move |_: u8| Order::Keep(Arc::clone(&first)));
            ctx.message_adapter(move |_: u16| Order::Keep(Arc::clone(&second)));
          },
          | Order::Hold(Holder::Timers) => {
            for (number, value) in notes.values(Holder::Timers).into_iter().enumerate() {
              timers.start_single_timer(number.to_string(), Order::Keep(value), NEVER).expect("the timer starts");
            }
          },
          | Order::Clear => stash.clear(),
          | Order::Hold(_) | Order::Keep(_) | Order::Ping | Order::StopTarget => {},
          | Order::End => {
            if *fills_mailbox.lock().unwrap() {
              let own = ctx.self_ref();
              let classic = own.classic_ref().expect("the reference of a running actor");
              for value in notes.values(Holder::Mailbox) {
                classic.tell(Plain, classic.no_sender());
                own.tell(Order::Keep(value));
              }
            }
            return Behaviors::stopped();
          },
        }
        Behaviors::same()
      };
      Behaviors::receive_with_signal(on_order, move |_, signal| {
        if matches!(signal, Signal::PostStop) {
          stopped.with(|journal| journal.post_stops += 1);
        }
        Behaviors::same()
      })
    })
  })
}

/// Starts and watches the target, passes the orders on, and answers a ping itself.
fn parent(notes: Notes, target: impl Fn() -> Behavior<Order> + Send + Sync + 'static) -> Behavior<Order> {
  Behaviors::setup(move |ctx| {
    let child = ctx.spawn(target(), "target");
    ctx.watch(&child);
    let (pings, ends) = (notes.clone(), notes.clone());
    Behaviors::receive_with_signal(
      move |ctx, order| {
        match order {
          | Order::StopTarget => ctx.stop(&child),
          | Order::Ping => pings.with(|journal| journal.answers += 1),
          | order => child.tell(order),
        }
        Behaviors::same()
      },
      move |_, signal| {
        if matches!(signal, Signal::Terminated(_)) {
          ends.with(|journal| journal.parent_told = true);
        }
        Behaviors::same()
      },
    )
  })
}

/// A system with the target and its parent, and with the owners that a walk starts.
pub(super) struct Stage {
  kit: Arc<ActorTestKit>,
  pub(super) owners: Owners,
  /// Passes the orders on to the target.
  pub(super) parent: ActorRef<Order>,
  notes: Notes,
}

impl Stage {
  pub(super) fn new() -> Self {
    let notes = Notes::default();
    Self::with_target(notes.clone(), move || target(notes.clone()))
  }

  pub(super) fn with_target(notes: Notes, target: impl Fn() -> Behavior<Order> + Send + Sync + 'static) -> Self {
    // The listener for dead letters would take the messages over, and drop each in a run of its own.
    let setup = ActorSystemSetup::empty().with_setup(DeadLetterSettings::new(DeadLetterLogLimit::Off, None));
    let kit = ActorTestKit::with_setup("TypedLeftoverDrop", setup);
    kit.system().classic().set_event_sink(Arc::new(notes.clone()));
    kit.system().classic().register_dead_letter_suppression::<Order>();
    let letters = notes.clone();
    let counting = kit.spawn(Behaviors::receive_message(move |letter: DeadLetter| {
      letters.with(|journal| journal.dead_letters += letter.with_message(|_: &Plain| 1).unwrap_or_default());
      Behaviors::same()
    }));
    kit.system().event_stream().tell(EventStream::subscribe(counting));
    let parent = kit.spawn(parent(notes.clone(), target));
    let kit = Arc::new(kit);
    let stage = Self { owners: Owners::new(Arc::clone(&kit), notes.clone()), kit, parent, notes };
    stage.run();
    stage
  }

  /// Lets every actor handle what waits for it.
  pub(super) fn run(&self) {
    self.kit.system().classic().downgrade().run_until_idle();
  }

  pub(super) fn order(&self, order: Order) {
    self.parent.tell(order);
    self.run();
  }

  pub(super) fn dropped(&self, holder: Holder) -> usize {
    self.notes.dropped(holder)
  }

  /// How many `Error`s tell of the drop of a value.
  pub(super) fn errors(&self) -> usize {
    self.notes.with(|journal| journal.errors)
  }

  /// How many messages reached the dead letters without a panic.
  pub(super) fn dead_letters(&self) -> usize {
    self.notes.with(|journal| journal.dead_letters)
  }

  pub(super) fn post_stops(&self) -> usize {
    self.notes.with(|journal| journal.post_stops)
  }

  pub(super) fn parent_is_told(&self) -> bool {
    self.notes.with(|journal| journal.parent_told)
  }

  /// The holders whose owner has come to its end, as its parent sees it.
  pub(super) fn told(&self) -> BTreeSet<Holder> {
    self.notes.with(|journal| journal.told.clone())
  }

  /// Returns whether the other actors of the system still run.
  pub(super) fn others_run(&self) -> bool {
    let answers = self.notes.with(|journal| journal.answers);
    self.order(Order::Ping);
    self.notes.with(|journal| journal.answers) == answers + 1
  }
}
