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

//! Pekko v2.0.0 parity tests for `TailChoppingPool` and `TailChoppingGroup`
//! (`TailChoppingSpec.scala`, #1254).

use core::time::Duration;
use fraktor_actor_kernel::kernel::actor::setup::{ActorSystemSetup, ClockSetup};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::deploy::GroupKind;
use fraktor_actor_kernel::kernel::actor::scheduler::ScheduleError;
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::actor::Status;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::routing::router_config::GroupRouterConfig;
use fraktor_actor_kernel::kernel::routing::router_config::PoolKind;
use fraktor_actor_kernel::kernel::routing::router_config::RouterConfig;
use fraktor_actor_kernel::kernel::routing::{AskTimeoutException, Broadcast};
use fraktor_actor_port::Clock;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
#[derive(Default)]
struct ManualClock(Mutex<Duration>);

impl ManualClock {
  fn advance(&self, delta: Duration) {
    let mut now = self.0.lock().unwrap();
    *now = now.saturating_add(delta);
  }
}

impl Clock for ManualClock {
  fn monotonic(&self) -> Duration {
    *self.0.lock().unwrap()
  }
}

struct CountingResponder {
  hits: Arc<AtomicUsize>,
  reply_on_receive: bool,
  reply_text: &'static str,
}

impl Actor for CountingResponder {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<&str>() == Some(&"broadcast-inc") {
      self.hits.fetch_add(1, Ordering::SeqCst);
      return Ok(());
    }
    self.hits.fetch_add(1, Ordering::SeqCst);
    if self.reply_on_receive {
      let sender = context.sender();
      context.tell(&sender, self.reply_text);
    }
    Ok(())
  }
}

fn new_world(name: &str) -> (ActorSystem, Arc<ManualClock>, ActorRef, Arc<Mutex<Vec<Message>>>) {
  let clock = Arc::new(ManualClock::default());
  let mut system = ActorSystem::with_setup(
    name,
    Arc::new(ChannelBoundary::new()),
    ActorSystemSetup::empty().with_setup(ClockSetup::new(clock.clone())),
  );
  let replies: Arc<Mutex<Vec<Message>>> = Arc::default();
  let probe = system.function_ref("probe", {
    let replies = replies.clone();
    move |_, message| replies.lock().unwrap().push(message)
  });
  (system, clock, probe, replies)
}

#[test]
fn tail_chopping_group_delivers_broadcast_to_all_routees() {
  let (mut system, _clock, probe, _replies) = new_world("TailChoppingBroadcastSpec");
  let c1 = Arc::new(AtomicUsize::new(0));
  let c2 = Arc::new(AtomicUsize::new(0));
  let a1 = system.actor_of(Props::new({
    let c1 = c1.clone();
    move || CountingResponder { hits: c1.clone(), reply_on_receive: false, reply_text: "ack" }
  }));
  let a2 = system.actor_of(Props::new({
    let c2 = c2.clone();
    move || CountingResponder { hits: c2.clone(), reply_on_receive: false, reply_text: "ack" }
  }));
  let group = system.actor_of(Props::empty().with_group_router(GroupRouterConfig::new(
    GroupKind::TailChopping { within: Duration::from_secs(1), interval: Duration::from_millis(100) },
    vec![a1.path().to_string(), a2.path().to_string()],
  )));
  system.run_until_idle();

  group.tell(Broadcast::new("broadcast-inc"), probe);
  system.run_until_idle();

  assert_eq!(c1.load(Ordering::SeqCst), 1);
  assert_eq!(c2.load(Ordering::SeqCst), 1);
}

#[test]
fn tail_chopping_group_returns_response_from_second_actor_after_interval() {
  let (mut system, clock, probe, replies) = new_world("TailChoppingSecondActorSpec");
  let silent_hits = Arc::new(AtomicUsize::new(0));
  let active_hits = Arc::new(AtomicUsize::new(0));
  let silent = system.actor_of(Props::new({
    let hits = silent_hits;
    move || CountingResponder { hits: hits.clone(), reply_on_receive: false, reply_text: "never" }
  }));
  let active = system.actor_of(Props::new({
    let hits = active_hits.clone();
    move || CountingResponder { hits: hits.clone(), reply_on_receive: true, reply_text: "ack" }
  }));
  let group = system.actor_of(Props::empty().with_group_router(GroupRouterConfig::new(
    GroupKind::TailChopping { within: Duration::from_secs(1), interval: Duration::from_millis(50) },
    vec![silent.path().to_string(), active.path().to_string()],
  )));
  system.run_until_idle();

  group.tell("work", probe);
  system.run_until_idle();
  if replies.lock().unwrap().is_empty() {
    // First randomly chosen routee was silent; advancing by `interval` asks the second.
    clock.advance(Duration::from_millis(50));
    system.run_until_idle();
  }

  let received = replies.lock().unwrap().drain(..).collect::<Vec<_>>();
  assert_eq!(received.len(), 1);
  assert_eq!(received[0].downcast_ref::<&str>(), Some(&"ack"));
  assert_eq!(active_hits.load(Ordering::SeqCst), 1);

  // Advancing past `within` must not emit a duplicate timeout failure.
  clock.advance(Duration::from_secs(2));
  system.run_until_idle();
  assert!(replies.lock().unwrap().is_empty());
}

#[test]
fn tail_chopping_group_fails_with_ask_timeout_when_no_routee_replies_within_deadline() {
  let (mut system, clock, probe, replies) = new_world("TailChoppingTimeoutSpec");
  let h1 = Arc::new(AtomicUsize::new(0));
  let h2 = Arc::new(AtomicUsize::new(0));
  let a1 = system.actor_of(Props::new({
    let h1 = h1.clone();
    move || CountingResponder { hits: h1.clone(), reply_on_receive: false, reply_text: "never" }
  }));
  let a2 = system.actor_of(Props::new({
    let h2 = h2.clone();
    move || CountingResponder { hits: h2.clone(), reply_on_receive: false, reply_text: "never" }
  }));
  let group = system.actor_of(Props::empty().with_group_router(GroupRouterConfig::new(
    GroupKind::TailChopping { within: Duration::from_millis(300), interval: Duration::from_millis(50) },
    vec![a1.path().to_string(), a2.path().to_string()],
  )));
  system.run_until_idle();

  group.tell("work", probe);
  system.run_until_idle();
  assert_eq!(h1.load(Ordering::SeqCst) + h2.load(Ordering::SeqCst), 1);

  clock.advance(Duration::from_millis(50));
  system.run_until_idle();
  assert_eq!(h1.load(Ordering::SeqCst), 1);
  assert_eq!(h2.load(Ordering::SeqCst), 1);
  assert!(replies.lock().unwrap().is_empty());

  clock.advance(Duration::from_millis(250));
  system.run_until_idle();
  let received = replies.lock().unwrap().drain(..).collect::<Vec<_>>();
  assert_eq!(received.len(), 1);
  let status = received[0].downcast_ref::<Status>().expect("Status::Failure");
  assert!(status.cause().is_some_and(|cause| cause.is::<AskTimeoutException>()));
}

#[test]
fn tail_chopping_pool_delivers_and_replies_immediately_when_first_routee_responds() {
  let (mut system, clock, probe, replies) = new_world("TailChoppingPoolSpec");
  let hits = Arc::new(AtomicUsize::new(0));
  let pool = system.actor_of(
    Props::new({
      let hits = hits.clone();
      move || CountingResponder { hits: hits.clone(), reply_on_receive: true, reply_text: "fast-ack" }
    })
    .with_router(RouterConfig::new(
      PoolKind::TailChopping { within: Duration::from_secs(5), interval: Duration::from_millis(100) },
      3,
    )),
  );
  system.run_until_idle();

  pool.tell("req", probe);
  system.run_until_idle();

  let received = replies.lock().unwrap().drain(..).collect::<Vec<_>>();
  assert_eq!(received.len(), 1);
  assert_eq!(received[0].downcast_ref::<&str>(), Some(&"fast-ack"));
  assert_eq!(hits.load(Ordering::SeqCst), 1);

  // Interval timer was cancelled on completion, so no backup requests are sent.
  clock.advance(Duration::from_secs(10));
  system.run_until_idle();
  assert_eq!(hits.load(Ordering::SeqCst), 1);
  assert!(replies.lock().unwrap().is_empty());
}

// Every delivery asks each routee once, an interval apart, in an order of its
// own (`TailChopping.scala:544-575`).
#[test]
fn tail_chopping_group_asks_every_routee_once_in_an_order_of_the_delivery() {
  const ROUTEES: usize = 5;
  let interval = Duration::from_millis(50);
  let (mut system, clock, probe, _replies) = new_world("TailChoppingOrderSpec");
  let hits: Vec<Arc<AtomicUsize>> = (0..ROUTEES).map(|_| Arc::default()).collect();
  let paths = hits
    .iter()
    .map(|hits| {
      let hits = hits.clone();
      let silent = move || CountingResponder { hits: hits.clone(), reply_on_receive: false, reply_text: "never" };
      system.actor_of(Props::new(silent)).path().to_string()
    })
    .collect();
  let kind = GroupKind::TailChopping { within: Duration::from_secs(1), interval };
  let group = system.actor_of(Props::empty().with_group_router(GroupRouterConfig::new(kind, paths)));
  system.run_until_idle();

  let mut orders = Vec::new();
  for delivery in 1..=10 {
    group.tell("work", probe.clone());
    system.run_until_idle();
    let mut order: Vec<usize> = Vec::new();
    for asked in 1..=ROUTEES {
      let new = (0..ROUTEES).filter(|&at| hits[at].load(Ordering::SeqCst) == delivery && !order.contains(&at));
      let new: Vec<usize> = new.collect();
      order.extend(new);
      assert_eq!(order.len(), asked, "one more routee after each interval");
      clock.advance(interval);
      system.run_until_idle();
    }
    clock.advance(Duration::from_secs(1));
    system.run_until_idle();
    assert!(hits.iter().all(|hits| hits.load(Ordering::SeqCst) == delivery), "nobody is asked twice");
    orders.push(order);
  }
  assert!(orders.iter().any(|order| order != &orders[0]), "the deliveries shuffle on their own");
}

#[test]
fn tail_chopping_rejects_zero_interval_without_asking_routees() {
  let (mut system, _clock, probe, replies) = new_world("TailChoppingZeroIntervalSpec");
  let hits = Arc::new(AtomicUsize::new(0));
  let pool = system.actor_of(
    Props::new({
      let hits = hits.clone();
      move || CountingResponder { hits: hits.clone(), reply_on_receive: true, reply_text: "ack" }
    })
    .with_router(RouterConfig::new(
      PoolKind::TailChopping { within: Duration::from_secs(1), interval: Duration::ZERO },
      3,
    )),
  );
  system.run_until_idle();

  pool.tell("req", probe);
  system.run_until_idle();

  assert_eq!(hits.load(Ordering::SeqCst), 0);
  let received = replies.lock().unwrap().drain(..).collect::<Vec<_>>();
  assert_eq!(received.len(), 1);
  let status = received[0].downcast_ref::<Status>().expect("Status::Failure");
  assert!(status.cause().is_some_and(|cause| cause.is::<ScheduleError>()));
}
