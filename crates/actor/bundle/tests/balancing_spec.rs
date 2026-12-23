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
//! `actor-tests/src/test/scala/org/apache/pekko/routing/BalancingSpec.scala`.
//!
//! The original marks its cases `pending` because a wait sometimes ran out on
//! its build machines (akka/akka#30860). The port runs them: a worker that
//! must not answer waits at a gate, so only a wait that is allowed to run out
//! (`expect_no_message`) depends on the clock, and a slow machine makes it
//! weaker instead of failing it.
//!
//! The deployments of the original set `pool-dispatcher.attempt-teamwork = on`,
//! which is the default of `BalancingDispatcher.scala:73-78`.

use std::collections::BTreeSet;
use std::num::NonZeroUsize;
use std::sync::{
  atomic::{AtomicUsize, Ordering},
  Arc, Condvar, Mutex,
};
use std::time::Duration;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::condvar::CondvarSignalFactory;
use fraktor_actor_adaptor_std::thread_pool::ForkJoinExecutorFactory;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::deploy::{Deployer, DeploymentSection, NumberOfInstances, RouterSelection};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, PoisonPill, Props, Terminated};
use fraktor_actor_kernel::kernel::dispatch::{DispatcherPrerequisites, Dispatchers, Throughput, DEFAULT_DISPATCHER_ID};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::routing::router_config::{FromConfig, PoolKind, RouterConfig};
use fraktor_testkit::test_kit::TestProbe;
use fraktor_testkit::test_kit_extension::TestTimeFactor;

/// The routees of every pool, fewer than the eight threads that run them.
const POOL_SIZE: usize = 5;
const ITERATIONS: usize = 100;
/// The original's `Await.result(_, 1.minute)`.
const AWAIT_LIMIT: Duration = Duration::from_secs(60);

fn dilated(duration: Duration) -> Duration {
  TestTimeFactor::from_env().dilated(duration)
}

/// Opens after `count` count-downs: `TestLatch`, and with a count of one the
/// `startOthers` promise.
#[derive(Clone)]
struct Latch(Arc<(Mutex<usize>, Condvar)>);

impl Latch {
  fn new(count: usize) -> Self {
    Self(Arc::new((Mutex::new(count), Condvar::new())))
  }

  fn count_down(&self) {
    let (count, opened) = &*self.0;
    let mut count = count.lock().unwrap();
    *count = count.saturating_sub(1);
    if *count == 0 {
      opened.notify_all();
    }
  }

  fn open(&self) {
    let (count, opened) = &*self.0;
    *count.lock().unwrap() = 0;
    opened.notify_all();
  }

  fn ready(&self) {
    let (count, opened) = &*self.0;
    let (count, timeout) =
      opened.wait_timeout_while(count.lock().unwrap(), dilated(AWAIT_LIMIT), |count| *count > 0).unwrap();
    assert!(!timeout.timed_out(), "the latch stayed at {}", *count);
  }
}

/// What the workers of one pool share.
#[derive(Clone)]
struct Shared {
  counter: Arc<AtomicUsize>,
  latch: Latch,
  start_others: Latch,
}

impl Shared {
  fn new() -> Self {
    Self { counter: Arc::new(AtomicUsize::new(1)), latch: Latch::new(POOL_SIZE), start_others: Latch::new(1) }
  }

  fn open() -> Self {
    Self { counter: Arc::new(AtomicUsize::new(1)), latch: Latch::new(0), start_others: Latch::new(0) }
  }

  fn worker(&self) -> Props {
    let shared = self.clone();
    Props::new(move || Worker { id: None, shared: shared.clone() })
  }
}

/// Opens both latches when a case ends, so that a failed assertion leaves no
/// thread waiting.
struct OpenOnDrop(Shared);

impl Drop for OpenOnDrop {
  fn drop(&mut self) {
    self.0.start_others.open();
    self.0.latch.open();
  }
}

struct Worker {
  id: Option<usize>,
  shared: Shared,
}

impl Actor for Worker {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<usize>() {
      let shared = &self.shared;
      let id = *self.id.get_or_insert_with(|| shared.counter.fetch_add(1, Ordering::SeqCst));
      shared.latch.count_down();
      if id == 1 {
        // wait for all routees to receive a message before processing
        shared.latch.ready();
      } else {
        // wait for the first worker to process messages before also processing
        shared.start_others.ready();
      }
      context.sender().tell(id, context.self_ref());
    }
    Ok(())
  }
}

struct Parent {
  pool: Option<ActorRef>,
}

impl Actor for Parent {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let props = Shared::open().worker().with_router(RouterConfig::new(PoolKind::Balancing, 2));
    self.pool = Some(context.actor_of_anonymous(props));
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(pool) = &self.pool {
      pool.forward(message, context);
    }
    Ok(())
  }
}

fn balancing_pool_of_5() -> DeploymentSection {
  DeploymentSection {
    router: RouterSelection::BalancingPool.into(),
    nr_of_instances: NumberOfInstances::Value(5).into(),
    ..DeploymentSection::empty()
  }
}

fn spec_system() -> ActorSystem {
  let deployer = Deployer::from_sections([
    ("/balancingPool-2".to_string(), balancing_pool_of_5()),
    ("/balancingPool-3".to_string(), balancing_pool_of_5()),
  ])
  .expect("the deployments are valid");
  let executor = Arc::new(ForkJoinExecutorFactory::new(NonZeroUsize::new(8).unwrap()));
  let setup = ActorSystemSetup::empty()
    .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
    .with_setup(Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, executor, Throughput::new(5)))
    .with_setup(deployer);
  ActorSystem::with_setup("BalancingSpec", Arc::new(ChannelBoundary::new()), setup)
}

fn receive_ids(probe: &mut TestProbe, count: usize) -> Vec<usize> {
  let replies = probe.receive_n(count, Duration::from_secs(30));
  replies.iter().map(|reply| *reply.downcast_ref::<usize>().expect("the reply is a worker's id")).collect()
}

fn deliver_in_a_balancing_fashion(props: impl FnOnce(Props) -> Props, name: &str) {
  let mut system = spec_system();
  let shared = Shared::new();
  let open_on_drop = OpenOnDrop(shared.clone());
  let pool = system.actor_of_named(props(shared.worker()), name).expect("the pool starts");
  let mut probe = TestProbe::new(&mut system);

  for i in 1..=ITERATIONS {
    probe.send(&pool, i);
  }

  // all but one worker are blocked
  let replies = receive_ids(&mut probe, ITERATIONS - POOL_SIZE + 1);
  // all replies from the unblocked worker so far
  assert_eq!(BTreeSet::from_iter(replies), BTreeSet::from([1]));
  probe.expect_no_message(dilated(Duration::from_secs(1)));

  // Now unblock the other workers from also making progress
  shared.start_others.open();
  let replies = receive_ids(&mut probe, POOL_SIZE - 1);
  // the remaining replies come from the blocked
  assert_eq!(BTreeSet::from_iter(replies), BTreeSet::from_iter(2..=POOL_SIZE));
  probe.expect_no_message(dilated(Duration::from_millis(500)));

  drop(open_on_drop);
  let mut watch_probe = TestProbe::new(&mut system);
  watch_probe.watch(&pool);
  pool.tell(PoisonPill, pool.no_sender());
  assert_eq!(watch_probe.expect_msg_type::<Terminated>().target(), &pool);
}

// "deliver messages in a balancing fashion when defined programmatically"
#[test]
fn deliver_messages_in_a_balancing_fashion_when_defined_programmatically() {
  let pool = RouterConfig::new(PoolKind::Balancing, POOL_SIZE);
  deliver_in_a_balancing_fashion(|worker| worker.with_router(pool), "balancingPool-1");
}

// "deliver messages in a balancing fashion when defined in config"
#[test]
fn deliver_messages_in_a_balancing_fashion_when_defined_in_config() {
  deliver_in_a_balancing_fashion(|worker| worker.with_from_config(FromConfig::default()), "balancingPool-2");
}

// "deliver messages in a balancing fashion when overridden in config"
#[test]
fn deliver_messages_in_a_balancing_fashion_when_overridden_in_config() {
  let pool = RouterConfig::new(PoolKind::Balancing, 1);
  deliver_in_a_balancing_fashion(|worker| worker.with_router(pool), "balancingPool-3");
}

// "work with anonymous actor names"
#[test]
fn work_with_anonymous_actor_names() {
  let mut system = spec_system();
  let mut probe = TestProbe::new(&mut system);
  // the dispatcher-id must not contain invalid config key characters (e.g. $a)
  let parent = system.actor_of(Props::new(|| Parent { pool: None }));
  probe.send(&parent, 1000_usize);
  probe.expect_msg_type::<usize>();
}

// "work with encoded actor names"
#[test]
fn work_with_encoded_actor_names() {
  let mut system = spec_system();
  let mut probe = TestProbe::new(&mut system);
  // URLEncoder.encode("abcå6#$€xyz", UTF_8); % is a valid config key character
  let name = "abc%C3%A56%23%24%E2%82%ACxyz";
  let parent = system.actor_of_named(Props::new(|| Parent { pool: None }), name).expect("the name is valid");
  probe.send(&parent, 1001_usize);
  probe.expect_msg_type::<usize>();
}
