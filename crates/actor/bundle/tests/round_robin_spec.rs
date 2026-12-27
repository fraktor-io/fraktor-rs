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
//! `actor-tests/src/test/scala/org/apache/pekko/routing/RoundRobinSpec.scala`.
//!
//! The original's `TestLatch`es count down from the routees; the port
//! counts up shared counters and checks them once the system is idle. Its
//! `Await.result(actor ? "hit")` asks one message at a time, as the port
//! does.

use core::time::Duration;
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::deploy::GroupKind;
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::actor::Terminated;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::routing::router_config::GroupRouterConfig;
use fraktor_actor_kernel::kernel::routing::router_config::PoolKind;
use fraktor_actor_kernel::kernel::routing::router_config::RouterConfig;
use fraktor_actor_kernel::kernel::routing::{
  management::AddRoutee, management::AdjustPoolSize, management::GetRoutees, management::RemoveRoutee,
  management::Routees, Broadcast, RoundRobinRoutingLogic, Routee, Router,
};

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
const CONNECTION_COUNT: usize = 10;
const ITERATION_COUNT: usize = 10;

fn system() -> ActorSystem {
  ActorSystem::new("RoundRobinSpec", Arc::new(ChannelBoundary::new()))
}

fn round_robin_pool(nr_of_instances: usize) -> RouterConfig {
  RouterConfig::new(PoolKind::RoundRobin, nr_of_instances)
}

fn routee_size(system: &mut ActorSystem, router: &ActorRef) -> usize {
  let ask = router.ask(GetRoutees);
  system.run_until_idle();
  let reply =
    ask.try_await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(1))).expect("the router answers");
  reply.downcast_ref::<Routees>().expect("the reply is Routees").routees().len()
}

fn ask<T: Clone + 'static>(system: &mut ActorSystem, target: &ActorRef, message: &'static str) -> T {
  let ask = target.ask(message);
  system.run_until_idle();
  let reply =
    ask.try_await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(1))).expect("the routee answers");
  reply.downcast_ref::<T>().cloned().expect("the reply has the expected type")
}

/// Counts the "hello"s and the stops of the routees: the original's
/// `helloLatch` and `stopLatch`.
#[derive(Clone, Default)]
struct Latches {
  hello: Arc<AtomicUsize>,
  stop: Arc<AtomicUsize>,
}

struct HelloRoutee(Latches);

impl Actor for HelloRoutee {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<&'static str>() == Some(&"hello") {
      self.0.hello.fetch_add(1, Ordering::SeqCst);
    };
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    self.0.stop.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }
}

fn hello_routee(latches: &Latches) -> Props {
  let latches = latches.clone();
  Props::new(move || HelloRoutee(latches.clone()))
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

/// A routee that answers "hit" with its name and counts the "end"s.
struct NameRoutee {
  done: Arc<AtomicUsize>,
}

impl Actor for NameRoutee {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    match message.downcast_ref::<&'static str>() {
      | Some(&"hit") => {
        let sender = context.sender();
        context.tell(&sender, context.self_ref().path().name().to_string());
      },
      | Some(&"end") => {
        self.done.fetch_add(1, Ordering::SeqCst);
      },
      | _ => {},
    };
    Ok(())
  }
}

struct EmptyBehavior;

impl Actor for EmptyBehavior {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

fn count<K: Ord>(replies: &mut BTreeMap<K, usize>, key: K) {
  *replies.entry(key).or_insert(0) += 1;
}

// --- "round robin pool" ---
#[test]
fn be_able_to_shut_down_its_instance() {
  let mut system = system();
  let latches = Latches::default();
  let actor =
    system.actor_of_named(hello_routee(&latches).with_router(round_robin_pool(5)), "round-robin-shutdown").unwrap();

  for _ in 0..5 {
    actor.tell("hello", system.dead_letters());
  }
  system.run_until_idle();
  assert_eq!(latches.hello.load(Ordering::SeqCst), 5);

  system.stop(&actor);
  system.run_until_idle();
  assert_eq!(latches.stop.load(Ordering::SeqCst), 5);
}

#[test]
fn deliver_messages_in_a_round_robin_fashion() {
  let mut system = system();
  let counter = Arc::new(AtomicUsize::new(0));
  let done = Arc::new(AtomicUsize::new(0));
  let routee = Props::new({
    let counter = Arc::clone(&counter);
    let done = Arc::clone(&done);
    move || IdRoutee { counter: Arc::clone(&counter), id: None, done: Arc::clone(&done) }
  });
  let actor = system.actor_of_named(routee.with_router(round_robin_pool(CONNECTION_COUNT)), "round-robin").unwrap();

  let mut replies = BTreeMap::new();
  for _ in 0..ITERATION_COUNT * CONNECTION_COUNT {
    let id: usize = ask(&mut system, &actor, "hit");
    count(&mut replies, id);
  }
  assert_eq!(counter.load(Ordering::SeqCst), CONNECTION_COUNT);

  actor.tell(Broadcast::new("end"), system.dead_letters());
  system.run_until_idle();
  assert_eq!(done.load(Ordering::SeqCst), CONNECTION_COUNT);

  assert!(replies.values().all(|&n| n == ITERATION_COUNT), "{replies:?}");
}

#[test]
fn deliver_a_broadcast_message_using_the_bang() {
  let mut system = system();
  let latches = Latches::default();
  let actor =
    system.actor_of_named(hello_routee(&latches).with_router(round_robin_pool(5)), "round-robin-broadcast").unwrap();

  actor.tell(Broadcast::new("hello"), system.dead_letters());
  system.run_until_idle();
  assert_eq!(latches.hello.load(Ordering::SeqCst), 5);

  system.stop(&actor);
  system.run_until_idle();
  assert_eq!(latches.stop.load(Ordering::SeqCst), 5);
}

#[test]
fn be_controlled_with_management_messages() {
  let mut system = system();
  let actor = system
    .actor_of_named(Props::new(|| EmptyBehavior).with_router(round_robin_pool(3)), "round-robin-managed")
    .unwrap();

  assert_eq!(routee_size(&mut system, &actor), 3);
  actor.tell(AdjustPoolSize::new(4), system.dead_letters());
  assert_eq!(routee_size(&mut system, &actor), 7);
  actor.tell(AdjustPoolSize::new(-2), system.dead_letters());
  assert_eq!(routee_size(&mut system, &actor), 5);

  // The original's `system.actorSelection("/user/other")`: the port builds
  // the path from the router's, a child of `/user`.
  let user_other = actor.path().parent().with_child("other");
  assert_eq!(user_other.to_string_without_address(), "/user/other");
  let other = Routee::ActorSelection(system.actor_selection(&user_other));
  actor.tell(AddRoutee::new(other.clone()), system.dead_letters());
  assert_eq!(routee_size(&mut system, &actor), 6);
  actor.tell(RemoveRoutee::new(other), system.dead_letters());
  assert_eq!(routee_size(&mut system, &actor), 5);
}

#[test]
fn not_shrink_below_1_routee_with_adjust_pool_size() {
  let mut system = system();
  let actor = system
    .actor_of_named(Props::new(|| EmptyBehavior).with_router(round_robin_pool(3)), "round-robin-min-one")
    .unwrap();

  assert_eq!(routee_size(&mut system, &actor), 3);
  actor.tell(AdjustPoolSize::new(-10), system.dead_letters());
  assert_eq!(routee_size(&mut system, &actor), 1);
}

// --- "round robin group" ---
// The original's group test shares its name with the pool's; the port
// names it after the group.
// under "round robin group must"
// "deliver messages in a round robin fashion"
#[test]
fn round_robin_group_delivers_messages_in_a_round_robin_fashion() {
  let mut system = system();
  let done = Arc::new(AtomicUsize::new(0));
  let paths: Vec<String> = (1..=CONNECTION_COUNT)
    .map(|n| {
      let done = Arc::clone(&done);
      let target = system
        .actor_of_named(Props::new(move || NameRoutee { done: Arc::clone(&done) }), &format!("target-{n}"))
        .unwrap();
      target.path().to_string_without_address()
    })
    .collect();
  let actor = system
    .actor_of_named(
      Props::empty().with_group_router(GroupRouterConfig::new(GroupKind::RoundRobin, paths)),
      "round-robin-group1",
    )
    .unwrap();

  let mut replies = BTreeMap::new();
  for _ in 0..ITERATION_COUNT * CONNECTION_COUNT {
    let id: String = ask(&mut system, &actor, "hit");
    count(&mut replies, id);
  }

  actor.tell(Broadcast::new("end"), system.dead_letters());
  system.run_until_idle();
  assert_eq!(done.load(Ordering::SeqCst), CONNECTION_COUNT);

  assert_eq!(replies.len(), CONNECTION_COUNT);
  assert!(replies.values().all(|&n| n == ITERATION_COUNT), "{replies:?}");
}

/// The original's actor that keeps a `Router(RoundRobinRoutingLogic())`.
struct RouterInActor {
  n: usize,
  router: Router,
}

impl Actor for RouterInActor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(props) = message.downcast_ref::<Props>() {
      self.n += 1;
      let child = context.actor_of(props.clone(), &format!("child-{}", self.n)).expect("the child starts");
      context.watch(&child)?;
      self.router = self.router.add_routee(Routee::ActorRef(child));
    } else if let Some(terminated) = message.downcast_ref::<Terminated>() {
      self.router = self.router.remove_routee(&Routee::ActorRef(terminated.target().clone()));
      if self.router.routees().is_empty() {
        let self_ref = context.self_ref();
        context.stop(&self_ref);
      }
    } else {
      self.router.route(message, context.sender(), &context.dead_letters());
    };
    Ok(())
  }
}

/// A child that answers "hit" with its name and stops on "end".
struct StoppingChild;

impl Actor for StoppingChild {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    match message.downcast_ref::<&'static str>() {
      | Some(&"hit") => {
        let sender = context.sender();
        context.tell(&sender, context.self_ref().path().name().to_string());
      },
      | Some(&"end") => {
        let self_ref = context.self_ref();
        context.stop(&self_ref);
      },
      | _ => {},
    };
    Ok(())
  }
}

struct Watcher {
  target: ActorRef,
  terminated: Arc<Mutex<Vec<ActorRef>>>,
}

impl Actor for Watcher {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    context.watch(&self.target)?;
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(terminated) = message.downcast_ref::<Terminated>() {
      self.terminated.lock().unwrap().push(terminated.target().clone());
    };
    Ok(())
  }
}

// under "round robin logic used in actor must"
// "deliver messages in a round robin fashion"
#[test]
fn round_robin_logic_used_in_actor_delivers_messages_in_a_round_robin_fashion() {
  let mut system = system();
  let actor = system.actor_of(Props::new(|| RouterInActor {
    n: 0,
    router: Router::new(Arc::new(RoundRobinRoutingLogic::new()), Vec::new()),
  }));
  for _ in 0..CONNECTION_COUNT {
    actor.tell(Props::new(|| StoppingChild), system.dead_letters());
  }
  system.run_until_idle();

  let mut replies = BTreeMap::new();
  for _ in 0..ITERATION_COUNT * CONNECTION_COUNT {
    let id: String = ask(&mut system, &actor, "hit");
    count(&mut replies, id);
  }

  let terminated = Arc::new(Mutex::new(Vec::new()));
  system.actor_of(Props::new({
    let target = actor.clone();
    let terminated = Arc::clone(&terminated);
    move || Watcher { target: target.clone(), terminated: Arc::clone(&terminated) }
  }));
  system.run_until_idle();
  actor.tell(Broadcast::new("end"), system.dead_letters());
  system.run_until_idle();
  assert_eq!(terminated.lock().unwrap().as_slice(), &[actor]);

  assert_eq!(replies.len(), CONNECTION_COUNT);
  assert!(replies.values().all(|&n| n == ITERATION_COUNT), "{replies:?}");
}
