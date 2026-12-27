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

//! Ports of Pekko v2.0.0
//! `actor-tests/src/test/scala/org/apache/pekko/routing/RandomSpec.scala`.
//!
//! The original's `TestLatch`es count down from the routees; the port
//! counts up shared counters and checks them once the system is idle.
//! The tests after the ported cases check the routing logic and the empty
//! pool, which the original does not.

use core::time::Duration;
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::dead_letter::DeadLetter;
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::routing::router_config::PoolKind;
use fraktor_actor_kernel::kernel::routing::router_config::RouterConfig;
use fraktor_actor_kernel::kernel::routing::selection::SelectedRoutee;
use fraktor_actor_kernel::kernel::routing::{Broadcast, RandomRoutingLogic, Routee, RoutingLogic};

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
fn new_system(name: &str) -> ActorSystem {
  ActorSystem::new(name, Arc::new(ChannelBoundary::new()))
}

fn random_pool(nr_of_instances: usize) -> RouterConfig {
  RouterConfig::new(PoolKind::Random, nr_of_instances)
}

struct IgnoringActor;

impl Actor for IgnoringActor {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

/// Counts what the original's `helloLatch` and `stopLatch` count.
#[derive(Clone, Default)]
struct Latches {
  hello: Arc<AtomicUsize>,
  stop: Arc<AtomicUsize>,
}

/// Answers "hello" with "world" when `reply` is set, else counts it.
struct HelloRoutee {
  latches: Latches,
  reply: bool,
}

impl Actor for HelloRoutee {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<&'static str>() != Some(&"hello") {
      return Ok(());
    }
    if self.reply {
      let sender = context.sender();
      context.tell(&sender, "world");
    } else {
      self.latches.hello.fetch_add(1, Ordering::SeqCst);
    };
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    self.latches.stop.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }
}

fn hello_routee(latches: &Latches, reply: bool) -> Props {
  let latches = latches.clone();
  Props::new(move || HelloRoutee { latches: latches.clone(), reply })
}

/// Stands for the original's `testActor`: counts the "world"s.
struct Worlds(Arc<AtomicUsize>);

impl Actor for Worlds {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<&'static str>() == Some(&"world") {
      self.0.fetch_add(1, Ordering::SeqCst);
    };
    Ok(())
  }
}

/// The original's routee with `lazy val id = counter.getAndIncrement()`.
struct IdRoutee {
  counter: Arc<AtomicUsize>,
  id: Option<usize>,
  done: Arc<AtomicUsize>,
}

impl Actor for IdRoutee {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    match message.downcast_ref::<&'static str>() {
      | Some(&"hit") => {
        let id = *self.id.get_or_insert_with(|| self.counter.fetch_add(1, Ordering::SeqCst));
        let sender = context.sender();
        context.tell(&sender, id);
      },
      | Some(&"end") => {
        self.done.fetch_add(1, Ordering::SeqCst);
      },
      | _ => {},
    };
    Ok(())
  }
}

struct DeadLetterCollector {
  payloads: Arc<Mutex<Vec<String>>>,
}

impl Actor for DeadLetterCollector {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(dead_letter) = message.downcast_ref::<DeadLetter>() {
      if let Some(&text) = dead_letter.message().downcast_ref::<&'static str>() {
        self.payloads.lock().unwrap().push(text.to_owned());
      }
    };
    Ok(())
  }
}

// --- "random pool" ---
#[test]
fn be_able_to_shut_down_its_instance() {
  let mut system = new_system("RandomSpec");
  let latches = Latches::default();
  let actor =
    system.actor_of_named(hello_routee(&latches, true).with_router(random_pool(7)), "random-shutdown").unwrap();
  let worlds = Arc::new(AtomicUsize::new(0));
  let test_actor = system.actor_of(Props::new({
    let worlds = Arc::clone(&worlds);
    move || Worlds(Arc::clone(&worlds))
  }));

  for _ in 0..5 {
    actor.tell("hello", test_actor.clone());
  }
  system.run_until_idle();
  assert_eq!(worlds.load(Ordering::SeqCst), 5);

  system.stop(&actor);
  system.run_until_idle();
  assert_eq!(latches.stop.load(Ordering::SeqCst), 7);
}

#[test]
fn deliver_messages_in_a_random_fashion() {
  const CONNECTION_COUNT: usize = 10;
  const ITERATION_COUNT: usize = 100;
  let mut system = new_system("RandomSpec");
  let counter = Arc::new(AtomicUsize::new(0));
  let done = Arc::new(AtomicUsize::new(0));
  let routee = Props::new({
    let counter = Arc::clone(&counter);
    let done = Arc::clone(&done);
    move || IdRoutee { counter: Arc::clone(&counter), id: None, done: Arc::clone(&done) }
  });
  let actor = system.actor_of_named(routee.with_router(random_pool(CONNECTION_COUNT)), "random").unwrap();

  let mut replies: BTreeMap<usize, usize> = (0..CONNECTION_COUNT).map(|i| (i, 0)).collect();
  for _ in 0..ITERATION_COUNT * CONNECTION_COUNT {
    let ask = actor.ask("hit");
    system.run_until_idle();
    let reply =
      ask.try_await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(1))).expect("the routee answers");
    let id = *reply.downcast_ref::<usize>().expect("the reply is the id");
    *replies.get_mut(&id).expect("an id below the connection count") += 1;
  }
  assert_eq!(counter.load(Ordering::SeqCst), CONNECTION_COUNT);

  actor.tell(Broadcast::new("end"), system.dead_letters());
  system.run_until_idle();
  assert_eq!(done.load(Ordering::SeqCst), CONNECTION_COUNT);

  assert!(replies.values().all(|&n| n > 0), "{replies:?}");
  assert_eq!(replies.values().sum::<usize>(), ITERATION_COUNT * CONNECTION_COUNT);
}

#[test]
fn deliver_a_broadcast_message_using_the_bang() {
  let mut system = new_system("RandomSpec");
  let latches = Latches::default();
  let actor =
    system.actor_of_named(hello_routee(&latches, false).with_router(random_pool(6)), "random-broadcast").unwrap();

  actor.tell(Broadcast::new("hello"), system.dead_letters());
  system.run_until_idle();
  assert_eq!(latches.hello.load(Ordering::SeqCst), 6);

  system.stop(&actor);
  system.run_until_idle();
  assert_eq!(latches.stop.load(Ordering::SeqCst), 6);
}

#[test]
fn random_routing_logic_returns_no_routee_for_empty_slice() {
  let logic = RandomRoutingLogic::new();
  let message = Message::new(1_u32);
  assert_eq!(logic.select(&message, &[]), SelectedRoutee::None);
}

#[test]
fn random_routing_logic_with_seed_is_deterministic_and_selects_valid_routees() {
  let mut system = new_system("RandomLogicSeed");
  let routees: Vec<Routee> = (0..5).map(|_| Routee::ActorRef(system.actor_of(Props::new(|| IgnoringActor)))).collect();
  system.run_until_idle();

  let logic_a = RandomRoutingLogic::with_seed(0x1234_5678_9ABC_DEF0);
  let logic_b = RandomRoutingLogic::with_seed(0x1234_5678_9ABC_DEF0);
  let message = Message::new(42_u32);

  let mut seq_a = Vec::new();
  let mut seq_b = Vec::new();
  for _ in 0..64 {
    let a = logic_a.select(&message, &routees);
    let b = logic_b.select(&message, &routees);
    assert!(
      matches!(a, SelectedRoutee::One(routee) if routees.contains(routee)),
      "selected routee must come from input slice"
    );
    seq_a.push(a);
    seq_b.push(b);
  }
  assert_eq!(seq_a, seq_b, "identical seeds must produce identical selection sequences");
}

#[test]
fn empty_random_pool_routes_to_dead_letters() {
  let mut system = new_system("RandomPoolEmpty");
  let dead_letters = Arc::new(Mutex::new(Vec::new()));
  let collector = system.actor_of(Props::new({
    let dead_letters = Arc::clone(&dead_letters);
    move || DeadLetterCollector { payloads: Arc::clone(&dead_letters) }
  }));
  assert!(system.event_stream().subscribe(Some(collector), EventClass::of::<DeadLetter>()));

  let router = system.actor_of(Props::new(|| IgnoringActor).with_router(RouterConfig::new(PoolKind::Random, 0)));

  router.tell("lost-random", system.dead_letters());
  system.run_until_idle();

  assert_eq!(*dead_letters.lock().unwrap(), vec!["lost-random".to_owned()]);
}
