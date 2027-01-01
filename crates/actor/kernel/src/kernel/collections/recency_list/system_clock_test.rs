// SPDX-License-Identifier: Apache-2.0
//
// Copyright 2024-2026 IDEO PLUS LLC
// Copyright 2026 The Fraktor Project Authors
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.

//! A `RecencyList` that an actor builds from the clock of its system.
//!
//! The actor takes the clock as `Shard.scala:493` does (`Clock(context.system)`), and uses the
//! list as the idle check of `EntityPassivationStrategy.scala` does. The shard itself is not
//! ported, so this is the test of the two together.

use alloc::{vec, vec::Vec};
use core::sync::atomic::{AtomicU64, Ordering};
use core::time::Duration;
use std::sync::Mutex;

use fraktor_actor_port::Clock as RealTime;

use super::RecencyList;
use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::scheduler::clock::{ClockExtension, ScheduledClockInterval};
use crate::kernel::actor::setup::{ActorSystemSetup, ClockSetup};
use crate::kernel::actor::supervision::ActorError;
use crate::kernel::actor::{Actor, ActorContext, Props};
use crate::kernel::message::Message;
use crate::kernel::sync::Arc;
use crate::kernel::tests::ChannelBoundary;

const IDLE: Duration = Duration::from_secs(10);

#[derive(Default)]
struct HandClock(AtomicU64);

impl RealTime for HandClock {
  fn monotonic(&self) -> Duration {
    Duration::from_secs(self.0.load(Ordering::SeqCst))
  }
}

/// An entity got a message.
struct Touched(&'static str);

/// The idle entities are to go.
struct RemoveIdle;

type Removed = Arc<Mutex<Vec<Vec<&'static str>>>>;

struct Shard {
  entities: Option<RecencyList<&'static str>>,
  removed: Removed,
}

impl Actor for Shard {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let clock = ClockExtension::get(&context.system()).expect("the system has a clock");
    self.entities = Some(RecencyList::new(clock));
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let entities = self.entities.as_mut().expect("the actor has started");
    if let Some(Touched(entity)) = message.downcast_ref() {
      entities.update(*entity);
    } else if message.downcast_ref::<RemoveIdle>().is_some() {
      self.removed.lock().expect("lock").push(entities.remove_least_recent_outside(IDLE));
    }
    Ok(())
  }
}

struct Rig {
  real_time: Arc<HandClock>,
  system: ActorSystem,
  shard: ActorRef,
  removed: Removed,
}

impl Rig {
  fn start(interval: Duration) -> Self {
    let real_time = Arc::new(HandClock::default());
    let setup = ActorSystemSetup::empty()
      .with_setup(ClockSetup::new(Arc::<HandClock>::clone(&real_time)))
      .with_setup(ScheduledClockInterval::new(interval));
    let mut system = ActorSystem::with_setup("RecencyListClock", Arc::new(ChannelBoundary::new()), setup);
    let removed = Removed::default();
    let shared = Arc::clone(&removed);
    let shard = system.actor_of(Props::new(move || Shard { entities: None, removed: Arc::clone(&shared) }));
    system.run_until_idle();
    Self { real_time, system, shard, removed }
  }

  fn pass(&mut self, seconds: u64) {
    self.real_time.0.fetch_add(seconds, Ordering::SeqCst);
    self.system.run_until_idle();
  }

  fn tell(&mut self, message: Message) {
    self.shard.tell(message, self.shard.no_sender());
    self.system.run_until_idle();
  }
}

/// The entity that got no message for longer than `IDLE` goes, and the other one stays.
fn removes_the_idle_entities(interval: Duration) {
  let mut rig = Rig::start(interval);
  rig.tell(Message::new(Touched("old")));
  rig.pass(6);
  rig.tell(Message::new(Touched("new")));
  rig.tell(Message::new(RemoveIdle));
  rig.pass(6);
  rig.tell(Message::new(RemoveIdle));
  rig.pass(6);
  rig.tell(Message::new(RemoveIdle));
  assert_eq!(*rig.removed.lock().expect("lock"), [vec![], vec!["old"], vec!["new"]]);

  drop(rig.system.terminate());
  rig.system.run_until_idle();
  assert!(rig.system.is_terminated());
}

#[test]
fn the_idle_values_go_by_the_clock_that_the_scheduler_updates() {
  removes_the_idle_entities(ScheduledClockInterval::default().duration());
}

#[test]
fn the_idle_values_go_by_the_clock_that_reads_the_real_time() {
  removes_the_idle_entities(Duration::ZERO);
}

/// The stamps of the scheduled clock differ although no time passes, and without an update
/// nothing becomes idle.
#[test]
fn nothing_becomes_idle_between_two_updates() {
  let mut rig = Rig::start(Duration::from_secs(60));
  rig.tell(Message::new(Touched("old")));
  rig.pass(30);
  rig.tell(Message::new(RemoveIdle));
  rig.pass(31);
  rig.tell(Message::new(RemoveIdle));
  assert_eq!(*rig.removed.lock().expect("lock"), [vec![], vec!["old"]]);
  drop(rig.system.terminate());
  rig.system.run_until_idle();
}
