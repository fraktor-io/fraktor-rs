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

//! The deadlines of routers in a system that its caller drives (#2635).
//!
//! Pekko v2.0.0 books them on the system's scheduler (`TailChopping.scala:91-106`,
//! `AskSupport.scala:728`) and takes a reply until the expiry runs
//! (`AskSupport.scala:615-630`). Its actor module has no system that is driven
//! by hand, so these cases are fraktor's own and are not counted in the ledger.

use std::mem;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::setup::{ActorSystemSetup, ClockSetup};
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props, Status};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::routing::router_config::{PoolKind, RouterConfig};
use fraktor_actor_kernel::kernel::routing::AskTimeoutException;
use fraktor_actor_port::Clock;

const WITHIN: Duration = Duration::from_secs(5);
const INTERVAL: Duration = Duration::from_secs(1);

#[derive(Default)]
struct ManualClock(Mutex<Duration>);

impl Clock for ManualClock {
  fn monotonic(&self) -> Duration {
    *self.0.lock().unwrap()
  }
}

/// Keeps the reply address of each question it gets.
struct Silent(Arc<Mutex<Vec<ActorRef>>>);

impl Actor for Silent {
  fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    self.0.lock().unwrap().push(context.sender());
    Ok(())
  }
}

/// A router whose routees do not answer by themselves, asked once.
struct World {
  system: ActorSystem,
  clock: Arc<ManualClock>,
  repliers: Arc<Mutex<Vec<ActorRef>>>,
  answers: Arc<Mutex<Vec<Message>>>,
}

impl World {
  fn ask(name: &str, pool: PoolKind, routees: usize) -> Self {
    let clock = Arc::new(ManualClock::default());
    let setup = ActorSystemSetup::empty().with_setup(ClockSetup::new(clock.clone()));
    let mut system = ActorSystem::with_setup(name, Arc::new(ChannelBoundary::new()), setup);
    let (repliers, answers) = (Arc::default(), Arc::<Mutex<Vec<Message>>>::default());
    let asked = Arc::clone(&repliers);
    let props = Props::new(move || Silent(Arc::clone(&asked))).with_router(RouterConfig::new(pool, routees));
    let router = system.actor_of(props);
    let got = Arc::clone(&answers);
    let asker = system.function_ref("asker", move |_: Option<&ActorRef>, message: Message| {
      got.lock().unwrap().push(message);
    });
    router.tell("question", asker);
    system.run_until_idle();
    Self { system, clock, repliers, answers }
  }

  fn move_to(&self, now: Duration) {
    *self.clock.0.lock().unwrap() = now;
  }

  fn asked(&self) -> usize {
    self.repliers.lock().unwrap().len()
  }

  fn answer(&mut self) -> Option<Message> {
    let mut answers = mem::take(&mut *self.answers.lock().unwrap());
    assert!(answers.len() <= 1, "the asker is answered once: {answers:?}");
    answers.pop()
  }
}

fn timed_out(answer: Option<Message>) -> bool {
  let answer = answer.expect("the asker is answered");
  answer.downcast_ref::<Status>().and_then(Status::cause).is_some_and(|cause| cause.is::<AskTimeoutException>())
}

#[test]
fn a_scatter_gather_reply_after_the_deadline_wins_until_the_expiry_runs() {
  let mut world = World::ask("LateGatherReply", PoolKind::ScatterGatherFirstCompleted { within: WITHIN }, 1);
  let replier = world.repliers.lock().unwrap()[0].clone();
  world.move_to(WITHIN + INTERVAL);
  replier.tell("late", world.system.dead_letters());
  world.system.run_until_idle();
  let answer = world.answer().expect("the asker is answered");
  assert_eq!(answer.downcast_ref::<&str>(), Some(&"late"));
}

#[test]
fn driving_the_system_until_the_deadline_expires_a_scatter_gather() {
  let mut world = World::ask("GatherByHand", PoolKind::ScatterGatherFirstCompleted { within: WITHIN }, 2);
  world.move_to(WITHIN - Duration::from_millis(1));
  world.system.run_until_idle();
  assert!(world.answer().is_none(), "the deadline has not come");
  world.move_to(WITHIN);
  assert!(world.system.await_envelope(Duration::ZERO), "the deadline is the next event of the system");
  world.system.run_until_idle();
  assert!(timed_out(world.answer()));
}

#[test]
fn driving_the_system_asks_the_next_routee_and_expires_a_tail_chopping() {
  let pool = PoolKind::TailChopping { within: WITHIN, interval: INTERVAL };
  let mut world = World::ask("TailChoppingByHand", pool, 2);
  assert_eq!(world.asked(), 1, "the first routee is asked at once");
  world.move_to(INTERVAL - Duration::from_millis(1));
  world.system.run_until_idle();
  assert_eq!(world.asked(), 1, "the interval has not come");
  world.move_to(INTERVAL);
  world.system.run_until_idle();
  assert_eq!(world.asked(), 2);
  assert!(world.answer().is_none());
  world.move_to(WITHIN);
  world.system.run_until_idle();
  assert!(timed_out(world.answer()));
}
