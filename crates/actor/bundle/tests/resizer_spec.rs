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
//! `actor-tests/src/test/scala/org/apache/pekko/routing/ResizerSpec.scala`.
//!
//! The original's `Resizer.fromConfig` reads the resizer of a deployment
//! section. The port reads it through the `Deployer`, which keeps the
//! resizer of a pool section in `DeployedRouter::Pool`; the sections are
//! round robin pools, as the original's `/router1` is.
//!
//! The original's pools run on threads and its routees sleep to stay busy;
//! the port drives the system by hand, so a routee is busy while the
//! messages sent to it wait for the next `run_until_idle`, and the head
//! handles `Resize` before the routees run.

use core::time::Duration;
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use std::sync::{
  atomic::{AtomicUsize, Ordering},
  Arc, Mutex,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::deploy::DefaultResizer;
use fraktor_actor_kernel::kernel::actor::deploy::DeployError;
use fraktor_actor_kernel::kernel::actor::deploy::DeployedResizer;
use fraktor_actor_kernel::kernel::actor::deploy::DeployedRouter;
use fraktor_actor_kernel::kernel::actor::deploy::Deployer;
use fraktor_actor_kernel::kernel::actor::deploy::DeploymentSection;
use fraktor_actor_kernel::kernel::actor::deploy::OptimalSizeExploringResizerSection;
use fraktor_actor_kernel::kernel::actor::deploy::ResizerSection;
use fraktor_actor_kernel::kernel::actor::deploy::RouterSelection;
use fraktor_actor_kernel::kernel::actor::error::ActorCreationError;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::Directive;
use fraktor_actor_kernel::kernel::actor::supervision::FailureCause;
use fraktor_actor_kernel::kernel::actor::supervision::SupervisorStrategy;
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::dispatch::{DispatcherConfig, DispatcherKind, Dispatchers};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::routing::management::AdjustPoolSize;
use fraktor_actor_kernel::kernel::routing::management::GetRoutees;
use fraktor_actor_kernel::kernel::routing::management::Routees;
use fraktor_actor_kernel::kernel::routing::router_config::FromConfig;
use fraktor_actor_kernel::kernel::routing::router_config::PoolKind;
use fraktor_actor_kernel::kernel::routing::router_config::RouterConfig;
use fraktor_actor_kernel::kernel::routing::DefaultOptimalSizeExploringResizer;
use fraktor_actor_kernel::kernel::routing::Resizer;
use fraktor_actor_kernel::kernel::routing::Routee;
use fraktor_testkit::test_actor_ref::CALLING_THREAD_DISPATCHER_ID;

/// The original's `TestLatch`, counted up instead of down.
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use std::sync;
#[derive(Clone, Default)]
struct Latch(Arc<AtomicUsize>);

impl Latch {
  fn count(&self) -> usize {
    self.0.load(Ordering::SeqCst)
  }
}

/// The original's `TestActor`, which counts down the latches it receives.
struct TestActor;

impl Actor for TestActor {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(latch) = message.downcast_ref::<Latch>() {
      latch.0.fetch_add(1, Ordering::SeqCst);
    };
    Ok(())
  }
}

/// Counts the messages the routees handled, as the original's routees answer
/// `"done"` to each.
struct Worker {
  done: Arc<AtomicUsize>,
}

impl Actor for Worker {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    self.done.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }
}

fn system() -> ActorSystem {
  ActorSystem::new("ResizerSpec", Arc::new(ChannelBoundary::new()))
}

/// A system whose calling-thread actors run where they are created.
fn calling_thread_system() -> ActorSystem {
  let calling_thread =
    DispatcherConfig { id: CALLING_THREAD_DISPATCHER_ID.to_string(), kind: DispatcherKind::CallingThread };
  let setup = ActorSystemSetup::empty().with_setup(Dispatchers::with_defaults().with_config_if_absent(calling_thread));
  ActorSystem::with_setup("ResizerSpec", Arc::new(ChannelBoundary::new()), setup)
}

/// The head of a pool, as its first routee sees it. Nobody finds the pool by its path
/// before `RoutedActorCell.start` has returned (`dungeon/Children.scala:321, 348`), so
/// `context.parent` is what a resizer can get.
#[derive(Clone, Default)]
struct HeadOfRoutee(Arc<Mutex<Option<ActorRef>>>);

impl HeadOfRoutee {
  /// A routee that runs as soon as it is created, and tells who its parent is.
  fn routee(&self) -> Props {
    let head = self.clone();
    Props::with_context(move |context| {
      *head.0.lock().unwrap() = Some(context.parent());
      TestActor
    })
    .with_dispatcher(CALLING_THREAD_DISPATCHER_ID)
  }

  fn get(&self) -> ActorRef {
    self.0.lock().unwrap().clone().expect("the first routee has run")
  }
}

fn round_robin(resizer: DefaultResizer) -> RouterConfig {
  RouterConfig::new(PoolKind::RoundRobin, 0).with_resizer(resizer)
}

fn routee_size(system: &mut ActorSystem, router: &ActorRef) -> usize {
  let ask = router.ask(GetRoutees);
  system.run_until_idle();
  let reply =
    ask.try_await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(1))).expect("the router answers");
  reply.downcast_ref::<Routees>().expect("the reply is Routees").routees().len()
}

/// The pool of the clamp cases after the two latches the original awaits.
fn clamp_pool(system: &mut ActorSystem) -> ActorRef {
  let resizer = DefaultResizer::new(2, 5, 1, 0.2, 0.3, 0.1, 100).unwrap();
  let router = system.actor_of(Props::new(|| TestActor).with_router(round_robin(resizer)));
  let latch = Latch::default();
  router.tell(latch.clone(), system.dead_letters());
  router.tell(latch.clone(), system.dead_letters());
  system.run_until_idle();
  assert_eq!(latch.count(), 2);
  router
}

/// `DefaultResizer(lowerBound, upperBound, ...)` with the original's
/// defaults for every value not named.
fn resizer(lower_bound: u32, upper_bound: u32) -> DefaultResizer {
  DefaultResizer::new(lower_bound, upper_bound, 1, 0.2, 0.3, 0.1, 10).expect("the values are valid")
}

fn resizer_from_config(resizer: Option<ResizerSection>) -> Option<DeployedResizer> {
  let section = DeploymentSection {
    router: RouterSelection::RoundRobinPool.into(),
    resizer: resizer.map_or_else(Default::default, Into::into),
    ..DeploymentSection::empty()
  };
  let deployer = Deployer::from_sections([("/router".to_string(), section)]).expect("the section is valid");
  match deployer.lookup_path("/router").expect("the section is deployed").router.clone() {
    | DeployedRouter::Pool { resizer, .. } => resizer,
    | other => panic!("a pool section deploys a pool, not {other:?}"),
  }
}

// --- "Resizer fromConfig" ---
// The original's `resizer { enabled = on }` falls back to the reference
// values; the port's section is `ResizerSection::default()`, which holds
// them. The port also reads the bounds of the spec's `/router1`, so a
// deployer that answered the defaults for every section would fail.
#[test]
fn load_default_resizer_from_config_when_resizer_is_enabled() {
  assert_eq!(
    resizer_from_config(Some(ResizerSection::default())),
    Some(DeployedResizer::Default(DefaultResizer::defaults()))
  );

  let router1 = ResizerSection { lower_bound: 2.into(), upper_bound: 3.into(), ..ResizerSection::default() };
  let resizer = resizer_from_config(Some(router1)).expect("the resizer is enabled");
  assert_eq!((resizer.lower_bound(), resizer.upper_bound()), (2, 3));
}

#[test]
fn load_metrics_based_resizer_from_config_when_optimal_size_exploring_resizer_is_enabled() {
  let section = DeploymentSection {
    router: RouterSelection::RoundRobinPool.into(),
    optimal_size_exploring_resizer: OptimalSizeExploringResizerSection {
      enabled: true.into(),
      ..OptimalSizeExploringResizerSection::default()
    }
    .into(),
    ..DeploymentSection::empty()
  };
  let deployer = Deployer::from_sections([("/router".to_string(), section)])
    .expect("an optimal-size-exploring resizer section is valid");
  match deployer.lookup_path("/router").expect("the section is deployed").router.clone() {
    | DeployedRouter::Pool { resizer: Some(DeployedResizer::OptimalSizeExploring(resizer)), .. } => {
      assert_eq!(
        resizer,
        DefaultOptimalSizeExploringResizer::from_section(&OptimalSizeExploringResizerSection::default()).unwrap()
      );
    },
    | other => panic!("expected a pool with DefaultOptimalSizeExploringResizer, not {other:?}"),
  }
}

#[test]
fn throws_exception_when_both_resizer_and_optimal_size_exploring_resizer_is_enabled() {
  let section = DeploymentSection {
    router: RouterSelection::RoundRobinPool.into(),
    resizer: ResizerSection::default().into(),
    optimal_size_exploring_resizer: OptimalSizeExploringResizerSection {
      enabled: true.into(),
      ..OptimalSizeExploringResizerSection::default()
    }
    .into(),
    ..DeploymentSection::empty()
  };
  let error = Deployer::from_sections([("/router".to_string(), section)]).expect_err("both resizers are refused");
  assert_eq!(
    error,
    DeployError::ResizerInitialization {
      reason: "cannot enable both resizer and optimal-size-exploring-resizer".to_string(),
    }
  );
}

#[test]
fn return_none_if_neither_resizer_is_enabled_which_is_default() {
  assert_eq!(resizer_from_config(None), None);
}

// --- "DefaultResizer" ---
#[test]
fn use_settings_to_evaluate_capacity() {
  let resizer = resizer(2, 3);

  assert_eq!(resizer.capacity(&[]), 2);

  let mut system = system();
  let current = [
    Routee::ActorRef(system.actor_of(Props::new(|| TestActor))),
    Routee::ActorRef(system.actor_of(Props::new(|| TestActor))),
  ];
  system.run_until_idle();
  assert_eq!(resizer.capacity(&current), 0);
}

#[test]
fn use_settings_to_evaluate_ramp_up() {
  // DefaultResizer(lowerBound = 2, upperBound = 10, rampupRate = 0.2)
  let resizer = resizer(2, 10);

  assert_eq!(resizer.rampup(9, 10), 0);
  assert_eq!(resizer.rampup(5, 5), 1);
  assert_eq!(resizer.rampup(6, 6), 2);
}

#[test]
fn use_settings_to_evaluate_backoff() {
  // DefaultResizer(lowerBound = 2, upperBound = 10, backoffThreshold = 0.3, backoffRate = 0.1)
  let resizer = resizer(2, 10);

  assert_eq!(resizer.backoff(10, 10), 0);
  assert_eq!(resizer.backoff(4, 10), 0);
  assert_eq!(resizer.backoff(3, 10), 0);
  assert_eq!(resizer.backoff(2, 10), -1);
  assert_eq!(resizer.backoff(0, 10), -1);
  assert_eq!(resizer.backoff(1, 9), -1);
  assert_eq!(resizer.backoff(0, 9), -1);
}

#[test]
fn be_possible_to_define_programmatically() {
  let mut system = system();
  let router = system.actor_of(Props::new(|| TestActor).with_router(round_robin(resizer(2, 3))));
  let latch = Latch::default();
  for _ in 0..3 {
    router.tell(latch.clone(), system.dead_letters());
  }
  system.run_until_idle();
  assert_eq!(latch.count(), 3);

  // messagesPerResize is 10 so there is no risk of additional resize
  assert_eq!(routee_size(&mut system, &router), 2);
}

#[test]
fn be_possible_to_define_in_configuration() {
  let section = DeploymentSection {
    router: RouterSelection::RoundRobinPool.into(),
    resizer: ResizerSection { lower_bound: 2.into(), upper_bound: 3.into(), ..ResizerSection::default() }.into(),
    ..DeploymentSection::empty()
  };
  let deployer = Deployer::from_sections([("/router1".to_string(), section)]).expect("the section is valid");
  let mut system = ActorSystem::with_setup(
    "ResizerSpec",
    Arc::new(ChannelBoundary::new()),
    ActorSystemSetup::empty().with_setup(deployer),
  );
  let router =
    system.actor_of_named(Props::new(|| TestActor).with_from_config(FromConfig::default()), "router1").unwrap();
  let latch = Latch::default();
  for _ in 0..3 {
    router.tell(latch.clone(), system.dead_letters());
  }
  system.run_until_idle();
  assert_eq!(latch.count(), 3);

  assert_eq!(routee_size(&mut system, &router), 2);
}

// The original keeps routees busy by sleeping in them; here a routee is busy
// while what was sent to it waits, and the head resizes before the routees
// run. Each `loop` of the original is one burst of messages and one run.
#[test]
fn grow_as_needed_under_pressure() {
  // make sure the pool starts at the expected lower limit and grows to the upper as needed
  let resizer = DefaultResizer::new(3, 5, 1, 0.1, 0.0, 0.0, 1).unwrap();
  let mut system = system();
  let done = Arc::new(AtomicUsize::new(0));
  let router = system.actor_of(
    Props::new({
      let done = Arc::clone(&done);
      move || Worker { done: Arc::clone(&done) }
    })
    .with_router(round_robin(resizer)),
  );

  // first message should create the minimum number of routees
  router.tell("echo", system.dead_letters());
  system.run_until_idle();
  assert_eq!(done.load(Ordering::SeqCst), 1);
  assert_eq!(routee_size(&mut system, &router), 3);

  let burst = |system: &mut ActorSystem, messages: usize| {
    let before = done.load(Ordering::SeqCst);
    for _ in 0..messages {
      router.tell(1_u32, system.dead_letters());
    }
    system.run_until_idle();
    assert_eq!(done.load(Ordering::SeqCst), before + messages);
  };

  // 2 more should go through without triggering more
  burst(&mut system, 2);
  assert_eq!(routee_size(&mut system, &router), 3);

  // a whole bunch should max it out
  for _ in 0..3 {
    burst(&mut system, 20);
  }
  assert_eq!(routee_size(&mut system, &router), 5);
}

#[test]
fn backoff() {
  let resizer = DefaultResizer::new(2, 5, 1, 1.0, 0.40, 1.0, 2).unwrap();
  let mut system = system();
  let done = Arc::new(AtomicUsize::new(0));
  let router = system.actor_of(
    Props::new({
      let done = Arc::clone(&done);
      move || Worker { done: Arc::clone(&done) }
    })
    .with_router(round_robin(resizer)),
  );
  system.run_until_idle();
  // One message first, so that the burst's first message takes an even
  // counter and its `Resize` reaches the head before the routees run.
  router.tell(0_i32, system.dead_letters());
  system.run_until_idle();

  // put some pressure on the router
  for _ in 0..15 {
    router.tell(150_i32, system.dead_letters());
  }
  system.run_until_idle();

  let z = routee_size(&mut system, &router);
  assert!(z > 2, "the pool grew under pressure: {z}");

  // let it cool down
  let mut cooled = false;
  for _ in 0..10 {
    router.tell(0_i32, system.dead_letters()); // trigger resize
    system.run_until_idle();
    if routee_size(&mut system, &router) < z {
      cooled = true;
      break;
    }
  }
  assert!(cooled, "the pool shrinks once its routees are idle");
}

#[test]
fn clamp_adjust_pool_size_growth_to_upper_bound() {
  let mut system = system();
  let router = clamp_pool(&mut system);
  assert_eq!(routee_size(&mut system, &router), 2);

  router.tell(AdjustPoolSize::new(10), system.dead_letters());
  assert_eq!(routee_size(&mut system, &router), 5);
}

#[test]
fn clamp_adjust_pool_size_shrink_to_lower_bound() {
  let mut system = system();
  let router = clamp_pool(&mut system);
  assert_eq!(routee_size(&mut system, &router), 2);

  router.tell(AdjustPoolSize::new(2), system.dead_letters());
  assert_eq!(routee_size(&mut system, &router), 4);

  router.tell(AdjustPoolSize::new(-10), system.dead_letters());
  assert_eq!(routee_size(&mut system, &router), 2);
}

// The initial resize creates its routees with the head's `actorOf`, so a
// routee whose deployment names a missing dispatcher refuses the router as
// `ConfigurationException` (`RoutedActorCell.scala:114-130`,
// `ActorRefProvider.scala:745-762`) instead of stopping the process.
fn refusing_routee_system() -> ActorSystem {
  let section = DeploymentSection { dispatcher: "missing".to_string().into(), ..DeploymentSection::empty() };
  let deployer =
    Deployer::from_sections([("/router/*".to_string(), section.clone()), ("/parent/router/*".to_string(), section)])
      .expect("the sections are valid");
  ActorSystem::with_setup(
    "ResizerSpec",
    Arc::new(ChannelBoundary::new()),
    ActorSystemSetup::empty().with_setup(deployer),
  )
}

#[test]
fn a_top_level_pool_whose_initial_resize_is_refused_does_not_start() {
  let mut system = refusing_routee_system();
  let router =
    system.actor_of_named(Props::new(|| TestActor).with_router(round_robin(resizer(1, 3))), "router").unwrap();
  system.run_until_idle();
  assert!(system.is_actor_terminated(&router), "the refused pool does not run");
}

struct Parent {
  outcome: Arc<sync::Mutex<Option<String>>>,
  pool: fn() -> RouterConfig,
}

impl Actor for Parent {
  fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    let result = context.actor_of(Props::new(|| TestActor).with_router((self.pool)()), "router");
    *self.outcome.lock().unwrap() = Some(match result {
      | Ok(_) => "created".to_string(),
      | Err(error) => format!("{error}"),
    });
    Ok(())
  }
}

/// The outcome of the parent's `context.actor_of` of `pool` in `system`.
fn child_pool_outcome(system: &mut ActorSystem, pool: fn() -> RouterConfig) -> String {
  let outcome = Arc::new(sync::Mutex::new(None));
  let parent = system
    .actor_of_named(
      Props::new({
        let outcome = Arc::clone(&outcome);
        move || Parent { outcome: Arc::clone(&outcome), pool }
      }),
      "parent",
    )
    .unwrap();
  system.run_until_idle();
  parent.tell(1_u32, system.dead_letters());
  system.run_until_idle();
  let tried = outcome.lock().unwrap().clone();
  tried.expect("the parent tried")
}

#[test]
fn a_child_pool_whose_initial_resize_is_refused_is_a_configuration_error() {
  let mut system = refusing_routee_system();
  let outcome = child_pool_outcome(&mut system, || round_robin(resizer(1, 3)));
  assert!(outcome.contains("Dispatcher [missing] not configured"), "{outcome}");
}

/// A user's resizer that throws when it is asked for the initial resize, or
/// when it resizes.
struct ThrowingResizer {
  on_time_check: bool,
}

impl Resizer for ThrowingResizer {
  fn is_time_for_resize(&self, _message_counter: u64) -> Result<bool, ActorError> {
    assert!(!self.on_time_check, "the resizer cannot tell the time");
    Ok(true)
  }

  fn resize(&self, _current_routees: &[Routee]) -> Result<i32, ActorError> {
    panic!("the resizer cannot resize")
  }
}

// The original's `preSuperStart` asks the resizer inside the `try` of
// `ActorRefProvider.scala:745-762`, so a resizer that throws refuses the
// router as `ConfigurationError`.
#[test]
fn a_pool_whose_resizer_throws_in_the_initial_resize_is_refused() {
  let mut system = system();
  let time_check = system
    .try_actor_of(
      Props::new(|| TestActor)
        .with_router(RouterConfig::new(PoolKind::RoundRobin, 1).with_resizer(ThrowingResizer { on_time_check: true })),
      Some("time-check"),
    )
    .unwrap();
  system.run_until_idle();
  assert!(system.is_actor_terminated(&time_check), "the attached pool whose time check threw does not run");

  let mut system = self::system();
  let top_level = system
    .actor_of_named(
      Props::new(|| TestActor)
        .with_router(RouterConfig::new(PoolKind::RoundRobin, 1).with_resizer(ThrowingResizer { on_time_check: false })),
      "resize",
    )
    .unwrap();
  system.run_until_idle();
  assert!(system.is_actor_terminated(&top_level), "the refused pool does not run");

  // The refused top-level pool fails the user guardian, so the child pools
  // are made in a system of their own.
  let mut system = self::system();
  let time_outcome = child_pool_outcome(&mut system, || {
    RouterConfig::new(PoolKind::RoundRobin, 1).with_resizer(ThrowingResizer { on_time_check: true })
  });
  assert!(time_outcome.contains("configuration problem while creating"), "{time_outcome}");

  let mut system = self::system();
  let outcome = child_pool_outcome(&mut system, || {
    RouterConfig::new(PoolKind::RoundRobin, 1).with_resizer(ThrowingResizer { on_time_check: false })
  });
  assert!(outcome.contains("configuration problem while creating"), "{outcome}");
}

/// A resizer that, in the initial resize, sends its own pool `latch` before
/// asking for two routees.
struct SendingResizer {
  head: HeadOfRoutee,
  latch: Latch,
}

impl Resizer for SendingResizer {
  fn is_time_for_resize(&self, message_counter: u64) -> Result<bool, ActorError> {
    Ok(message_counter == 0)
  }

  fn resize(&self, current_routees: &[Routee]) -> Result<i32, ActorError> {
    let pool = self.head.get();
    pool.tell(self.latch.clone(), pool.clone());
    Ok(2 - i32::try_from(current_routees.len()).expect("a small pool"))
  }
}

/// Creates the pool of [`SendingResizer`] with `context.actor_of`.
struct SendingParent {
  latch: Latch,
}

impl Actor for SendingParent {
  fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    let head = HeadOfRoutee::default();
    let resizer = SendingResizer { head: head.clone(), latch: self.latch.clone() };
    let pool = RouterConfig::new(PoolKind::RoundRobin, 1).with_resizer(resizer);
    context.actor_of(head.routee().with_router(pool), "router").expect("the pool is created");
    Ok(())
  }
}

// The original's router is an `UnstartedCell` until `RoutedActorCell.start`,
// `preSuperStart` included, has returned, and what is sent to it meanwhile is
// queued and routed once the started cell replaces it
// (`RepointableActorRef.scala:112-133`). A message the initial resize sends
// to its pool therefore reaches a routee the resize made.
#[test]
fn a_message_sent_to_a_child_pool_in_its_initial_resize_reaches_a_routee() {
  let mut system = calling_thread_system();
  let latch = Latch::default();
  let parent = system
    .actor_of_named(
      Props::new({
        let latch = latch.clone();
        move || SendingParent { latch: latch.clone() }
      }),
      "parent",
    )
    .unwrap();
  system.run_until_idle();
  parent.tell(1_u32, system.dead_letters());
  system.run_until_idle();
  assert_eq!(latch.count(), 1, "the message the resize sent reached a routee");
}

/// A resizer that sends its own pool a message during the initial resize and
/// then throws when `is_time_for_resize` runs for that held message.
struct ThrowingAfterHoldResizer {
  head: HeadOfRoutee,
  latch: Latch,
}

impl Resizer for ThrowingAfterHoldResizer {
  fn is_time_for_resize(&self, message_counter: u64) -> Result<bool, ActorError> {
    assert!(message_counter == 0, "is_time_for_resize failed while draining held messages");
    Ok(true)
  }

  fn resize(&self, current_routees: &[Routee]) -> Result<i32, ActorError> {
    let pool = self.head.get();
    pool.tell(self.latch.clone(), pool.clone());
    Ok(2 - i32::try_from(current_routees.len()).expect("a small pool"))
  }
}

struct ThrowingAfterHoldParent {
  latch: Latch,
  outcome: Arc<Mutex<Option<String>>>,
}

impl Actor for ThrowingAfterHoldParent {
  fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    let head = HeadOfRoutee::default();
    let resizer = ThrowingAfterHoldResizer { head: head.clone(), latch: self.latch.clone() };
    let pool = RouterConfig::new(PoolKind::RoundRobin, 1).with_resizer(resizer);
    let error = context
      .actor_of(head.routee().with_router(pool), "router")
      .expect_err("throwing while draining held messages refuses the pool");
    let ActorCreationError::Configuration(error) = error else {
      panic!("expected ConfigurationError, got {error:?}");
    };
    let cause = error.with_cause_ref::<&'static str, _>(|message| *message).expect("cause is readable");
    assert_eq!(cause, Some("is_time_for_resize failed while draining held messages"));
    *self.outcome.lock().unwrap() = Some(format!("{error}"));
    Ok(())
  }
}

#[test]
fn a_child_pool_whose_resizer_throws_while_draining_a_held_message_is_refused() {
  let mut system = calling_thread_system();
  let latch = Latch::default();
  let outcome = Arc::new(Mutex::new(None));
  let parent = system
    .actor_of_named(
      Props::new({
        let latch = latch.clone();
        let outcome = Arc::clone(&outcome);
        move || ThrowingAfterHoldParent { latch: latch.clone(), outcome: Arc::clone(&outcome) }
      }),
      "parent",
    )
    .unwrap();
  system.run_until_idle();
  parent.tell(1_u32, system.dead_letters());
  system.run_until_idle();
  let outcome = outcome.lock().unwrap().clone().expect("parent recorded the creation error");
  assert!(outcome.contains("configuration problem while creating"), "{outcome}");
  assert_eq!(latch.count(), 0, "no routee received the held message after start failed");
}

struct CountingResizer {
  time_checks: Arc<AtomicUsize>,
}

impl Resizer for CountingResizer {
  fn is_time_for_resize(&self, message_counter: u64) -> Result<bool, ActorError> {
    self.time_checks.fetch_add(1, Ordering::AcqRel);
    Ok(message_counter == 0)
  }

  fn resize(&self, current_routees: &[Routee]) -> Result<i32, ActorError> {
    Ok(2 - i32::try_from(current_routees.len()).expect("a small pool"))
  }
}

#[test]
fn an_attached_pool_does_not_call_is_time_for_resize_before_start() {
  let mut system = system();
  let time_checks = Arc::new(AtomicUsize::new(0));
  let pool =
    RouterConfig::new(PoolKind::RoundRobin, 0).with_resizer(CountingResizer { time_checks: Arc::clone(&time_checks) });
  let router = system.actor_of_named(Props::new(|| TestActor).with_router(pool), "attached").unwrap();
  assert_eq!(time_checks.load(Ordering::Acquire), 0, "Attach defers is_time_for_resize(0) until start");
  system.run_until_idle();
  assert_eq!(time_checks.load(Ordering::Acquire), 1, "start runs is_time_for_resize(0) once");
  assert_eq!(routee_size(&mut system, &router), 2);
}

struct FlakyInitialResizer {
  attempts: Arc<AtomicUsize>,
}

impl Resizer for FlakyInitialResizer {
  fn is_time_for_resize(&self, message_counter: u64) -> Result<bool, ActorError> {
    Ok(message_counter == 0)
  }

  fn resize(&self, current_routees: &[Routee]) -> Result<i32, ActorError> {
    let attempt = self.attempts.fetch_add(1, Ordering::AcqRel);
    assert!(attempt > 0, "first initial resize fails");
    Ok(2 - i32::try_from(current_routees.len()).expect("a small pool"))
  }
}

// `cell.start()` throws out of `point`, so the parent fails and restarts, and the pool
// stays an `UnstartedCell` that nothing starts again
// (`RepointableActorRef.scala:112-135`, `ActorCell.scala:541-544, 730-733`, #3039).
#[test]
fn an_attached_pool_whose_initial_resize_fails_is_not_started_again() {
  let mut system = system();
  let restarts = Arc::new(AtomicUsize::new(0));
  let parent_props = Props::new({
    let restarts = Arc::clone(&restarts);
    move || KeepingParent { restarts: Arc::clone(&restarts) }
  });
  let parent = system.actor_of_named(parent_props, "supervisor").unwrap();
  system.run_until_idle();

  let attempts = Arc::new(AtomicUsize::new(0));
  let pool =
    RouterConfig::new(PoolKind::RoundRobin, 0).with_resizer(FlakyInitialResizer { attempts: Arc::clone(&attempts) });
  let restart = SupervisorStrategy::one_for_one(3).with_decider(|_, _| Directive::Restart);
  let router = system
    .downgrade()
    .try_spawn_child(&parent, Props::new(|| TestActor).with_router(pool), Some("pool"), restart)
    .unwrap();
  let latch = Latch::default();
  router.tell(latch.clone(), system.dead_letters());
  system.run_until_idle();
  router.tell(latch.clone(), system.dead_letters());
  system.run_until_idle();

  assert_eq!(restarts.load(Ordering::Acquire), 1, "the parent fails with what the resizer threw");
  assert_eq!(attempts.load(Ordering::Acquire), 1, "nothing runs the initial resize again");
  assert!(!system.is_actor_terminated(&router), "the pool stays unstarted");
  assert_eq!(latch.count(), 0, "nobody takes what the pool is sent");
}

const LATE: &str = "the resizer cannot tell the time of a later message";

/// A resizer that fails for the first message, by an error it returns or by a
/// value it throws.
struct LateFailingResizer {
  throws: bool,
}

impl Resizer for LateFailingResizer {
  fn is_time_for_resize(&self, message_counter: u64) -> Result<bool, ActorError> {
    match message_counter {
      | 0 => Ok(false),
      | _ if self.throws => panic!("{}", String::from(LATE)),
      | _ => Err(ActorError::custom(String::from(LATE))),
    }
  }

  fn resize(&self, _current_routees: &[Routee]) -> Result<i32, ActorError> {
    Ok(0)
  }
}

/// Keeps its children over a restart and counts its restarts.
struct KeepingParent {
  restarts: Arc<AtomicUsize>,
}

impl Actor for KeepingParent {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }

  fn pre_restart(
    &mut self,
    _context: &mut ActorContext<'_>,
    _reason: &FailureCause,
    _message: Option<&Message>,
  ) -> Result<(), ActorError> {
    self.restarts.fetch_add(1, Ordering::AcqRel);
    Ok(())
  }
}

// `replaceWith` throws out of `point` after `cell.start()`, so the parent fails
// and the head, whose cell has been swapped in, goes on
// (`RepointableActorRef.scala:129-131, 224-250`, #2652).
#[test]
fn an_attached_pool_whose_resizer_throws_for_a_held_message_fails_its_parent_and_goes_on() {
  let mut system = system();
  let latch = Latch::default();
  let restarts = Arc::new(AtomicUsize::new(0));
  let parent_props = Props::new({
    let restarts = Arc::clone(&restarts);
    move || KeepingParent { restarts: Arc::clone(&restarts) }
  });
  let parent = system.actor_of_named(parent_props, "parent").unwrap();
  system.run_until_idle();

  let head = HeadOfRoutee::default();
  let resizer = ThrowingAfterHoldResizer { head: head.clone(), latch: latch.clone() };
  let pool = RouterConfig::new(PoolKind::RoundRobin, 0).with_resizer(resizer);
  let router = system
    .downgrade()
    .try_spawn_child(
      &parent,
      Props::new(|| TestActor).with_router(pool),
      Some("router"),
      SupervisorStrategy::default_strategy(),
    )
    .unwrap();
  *head.0.lock().unwrap() = Some(router.clone());
  system.run_until_idle();

  assert_eq!(restarts.load(Ordering::Acquire), 1, "the parent fails with what the resizer threw");
  assert!(!system.is_actor_terminated(&router), "the started head goes on");
  assert_eq!(latch.count(), 0, "the message that threw is not routed");
}

/// Creates the actor that sends to `pool`, and keeps what it fails with.
struct SendersParent {
  pool: ActorRef,
  latch: Latch,
  failures: Arc<Mutex<Vec<String>>>,
}

struct Sender {
  pool: ActorRef,
  latch: Latch,
}

impl Actor for Sender {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    self.pool.tell(self.latch.clone(), self.pool.no_sender());
    Ok(())
  }
}

impl Actor for SendersParent {
  fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    let (pool, latch) = (self.pool.clone(), self.latch.clone());
    let sender = context
      .actor_of(Props::new(move || Sender { pool: pool.clone(), latch: latch.clone() }), "sender")
      .expect("the sender is created");
    context.tell(&sender, 1_u32);
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    let failures = Arc::clone(&self.failures);
    SupervisorStrategy::one_for_one(3).with_decider(move |_, cause| {
      let text = cause.with_ref::<String, _>(String::clone).expect("the cause is readable");
      failures.lock().unwrap().push(text.unwrap_or_else(|| "another failure".into()));
      Directive::Stop
    })
  }
}

// `ResizablePoolCell.sendMessage` asks the resizer outside any `try`
// (`Resizer.scala:302-309`), so the failure reaches the actor that sends and
// the message is not routed.
#[test]
fn a_resizer_that_fails_for_a_later_message_fails_its_sender() {
  for throws in [false, true] {
    let mut system = system();
    let latch = Latch::default();
    let pool = RouterConfig::new(PoolKind::RoundRobin, 1).with_resizer(LateFailingResizer { throws });
    let pool = system.actor_of_named(Props::new(|| TestActor).with_router(pool), "pool").unwrap();
    system.run_until_idle();
    let failures = Arc::new(Mutex::new(Vec::new()));
    let parent = system
      .actor_of_named(
        Props::new({
          let (pool, latch, failures) = (pool.clone(), latch.clone(), Arc::clone(&failures));
          move || SendersParent { pool: pool.clone(), latch: latch.clone(), failures: Arc::clone(&failures) }
        }),
        "parent",
      )
      .unwrap();
    system.run_until_idle();
    parent.tell(1_u32, system.dead_letters());
    system.run_until_idle();
    assert_eq!(*failures.lock().unwrap(), [LATE], "throws: {throws}");
    assert_eq!(latch.count(), 0, "the message is not routed (throws: {throws})");
    assert!(!system.is_actor_terminated(&pool), "the pool goes on (throws: {throws})");
  }
}
