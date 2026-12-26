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

//! Regression tests for `DefaultOptimalSizeExploringResizer` and `OptimalResizerPolicy` (#1693).

use core::time::Duration;
use std::{
  collections::BTreeMap,
  sync::{
    atomic::{AtomicU64, Ordering},
    Arc,
  },
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::deploy::DeployError;
use fraktor_actor_kernel::kernel::actor::deploy::Deployer;
use fraktor_actor_kernel::kernel::actor::deploy::DeploymentSection;
use fraktor_actor_kernel::kernel::actor::deploy::OptimalSizeExploringResizerSection;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::supervision::SupervisorStrategy;
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::routing::management::GetRoutees;
use fraktor_actor_kernel::kernel::routing::management::Routees;
use fraktor_actor_kernel::kernel::routing::router_config::PoolKind;
use fraktor_actor_kernel::kernel::routing::router_config::RouterConfig;
use fraktor_actor_kernel::kernel::routing::DefaultOptimalSizeExploringResizer;
use fraktor_actor_kernel::kernel::routing::Resizer;
use fraktor_actor_kernel::kernel::routing::Routee;
use fraktor_actor_port::Clock;
use fraktor_testkit::test_kit_extension::TestTimeFactor;

struct FixedClock(AtomicU64);

impl Clock for FixedClock {
  fn monotonic(&self) -> Duration {
    Duration::from_nanos(self.0.load(Ordering::SeqCst))
  }
}

struct DummyActor;

impl Actor for DummyActor {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

fn routees(system: &mut ActorSystem, count: usize) -> Vec<Routee> {
  let list: Vec<Routee> = (0..count).map(|_| Routee::ActorRef(system.actor_of(Props::new(|| DummyActor)))).collect();
  system.run_until_idle();
  list
}

fn pool_size(system: &mut ActorSystem, router: &ActorRef) -> usize {
  let ask = router.ask(GetRoutees);
  system.run_until_idle();
  let reply = ask
    .try_await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(1)))
    .expect("router answers GetRoutees");
  reply.downcast_ref::<Routees>().expect("Routees reply").routees().len()
}

#[test]
fn explore_step_matches_pekko_exclusive_upper_bound() {
  let mut system = ActorSystem::new("ExplorePekkoBound", Arc::new(ChannelBoundary::new()));
  let section = OptimalSizeExploringResizerSection {
    upper_bound: 30.into(),
    explore_step_size: 0.3.into(),
    chance_of_exploration: 1.0.into(),
    ..OptimalSizeExploringResizerSection::default()
  };
  let resizer = DefaultOptimalSizeExploringResizer::from_section(&section).unwrap();
  let mut log = BTreeMap::new();
  log.insert(10, Duration::from_millis(2));
  resizer.set_performance_log(log);

  let current = routees(&mut system, 10);
  let mut saw_one = false;
  let mut saw_two = false;
  for _ in 0..200 {
    let delta = resizer.resize(&current).unwrap();
    assert!(delta.abs() == 1 || delta.abs() == 2, "Pekko v2.0.0 nextInt(3) clamped to >= 1 must yield 1 or 2: {delta}");
    if delta.abs() == 1 {
      saw_one = true;
    } else if delta.abs() == 2 {
      saw_two = true;
    }
  }
  assert!(saw_one && saw_two, "sampling must cover both 1 and 2");
}

#[test]
fn optimize_includes_current_size_in_right_adjacent_range() {
  let mut system = ActorSystem::new("OptimizePekkoRange", Arc::new(ChannelBoundary::new()));
  let section = OptimalSizeExploringResizerSection {
    upper_bound: 30.into(),
    chance_of_exploration: 0.0.into(),
    optimization_range: 4.into(),
    ..OptimalSizeExploringResizerSection::default()
  };
  let resizer = DefaultOptimalSizeExploringResizer::from_section(&section).unwrap();
  let mut log = BTreeMap::new();
  log.insert(8, Duration::from_millis(5));
  log.insert(9, Duration::from_millis(4));
  log.insert(10, Duration::from_millis(3));
  log.insert(11, Duration::from_millis(4));
  log.insert(12, Duration::from_millis(1));
  log.insert(13, Duration::from_nanos(1));
  resizer.set_performance_log(log);

  let current = routees(&mut system, 10);
  // Pekko v2.0.0: left takes (9, 8) and right takes (10, 11) including current_size=10;
  // fastest in 8..=11 is 10 -> 0.
  assert_eq!(resizer.resize(&current).unwrap(), 0);
}

#[test]
fn from_section_rejects_nan_parameters() {
  let nan_cases = [
    OptimalSizeExploringResizerSection {
      chance_of_ramping_down_when_full: f64::NAN.into(),
      ..OptimalSizeExploringResizerSection::default()
    },
    OptimalSizeExploringResizerSection {
      chance_of_exploration: f64::NAN.into(),
      ..OptimalSizeExploringResizerSection::default()
    },
    OptimalSizeExploringResizerSection {
      weight_of_latest_metric: f64::NAN.into(),
      ..OptimalSizeExploringResizerSection::default()
    },
    OptimalSizeExploringResizerSection {
      explore_step_size: f64::NAN.into(),
      ..OptimalSizeExploringResizerSection::default()
    },
    OptimalSizeExploringResizerSection {
      downsize_ratio: f64::NAN.into(),
      ..OptimalSizeExploringResizerSection::default()
    },
  ];
  for section in &nan_cases {
    assert!(
      matches!(DefaultOptimalSizeExploringResizer::from_section(section), Err(DeployError::InvalidResizer { .. })),
      "NaN parameter must be rejected"
    );
  }
}

#[test]
fn optimize_movement_handles_i32_max_without_overflow() {
  let section = OptimalSizeExploringResizerSection {
    lower_bound: 0.into(),
    upper_bound: (i32::MAX as u32).into(),
    chance_of_exploration: 0.0.into(),
    ..OptimalSizeExploringResizerSection::default()
  };
  let resizer = DefaultOptimalSizeExploringResizer::from_section(&section).unwrap();
  let mut log = BTreeMap::new();
  log.insert(i32::MAX, Duration::from_nanos(1));
  resizer.set_performance_log(log);
  assert_eq!(resizer.resize(&[]).unwrap(), 1_073_741_824);
}

#[test]
fn initial_resize_failure_restores_record_for_same_timestamp_retry() {
  let refusing_routee = DeploymentSection { dispatcher: "missing".to_string().into(), ..DeploymentSection::empty() };
  let deployer = Deployer::from_sections([("/parent/failing-pool/*".to_string(), refusing_routee)])
    .expect("valid deployment section");
  let mut system = ActorSystem::with_setup(
    "RetryInitialResize",
    Arc::new(ChannelBoundary::new()),
    ActorSystemSetup::empty().with_setup(deployer),
  );
  let parent = system.actor_of_named(Props::new(|| DummyActor), "parent").unwrap();
  system.run_until_idle();
  let clock = Arc::new(FixedClock(AtomicU64::new(10_000_000_000)));
  let section = OptimalSizeExploringResizerSection {
    lower_bound: 2.into(),
    upper_bound: 6.into(),
    action_interval: Duration::from_secs(60).into(),
    ..OptimalSizeExploringResizerSection::default()
  };
  let resizer = DefaultOptimalSizeExploringResizer::from_section(&section)
    .unwrap()
    .with_clock(Arc::clone(&clock) as Arc<dyn Clock>);

  let failing_pool = RouterConfig::new(PoolKind::RoundRobin, 0).with_resizer(resizer.clone());
  let failed = system
    .downgrade()
    .try_spawn_child(
      &parent,
      Props::new(|| DummyActor).with_router(failing_pool),
      Some("failing-pool"),
      SupervisorStrategy::default_strategy(),
    )
    .expect("the parent starts the pool in its own turn");
  system.run_until_idle();
  assert!(!system.is_actor_terminated(&failed), "the pool stays unstarted (`RepointableActorRef.scala:112-135`)");
  assert!(resizer.record().check_time().is_none(), "initial_resize failure must restore prior ResizeRecord");

  let retry_pool = RouterConfig::new(PoolKind::RoundRobin, 0).with_resizer(resizer);
  let router = system.actor_of(Props::new(|| DummyActor).with_router(retry_pool));
  system.run_until_idle();

  assert!(!system.is_actor_terminated(&router));
  assert_eq!(pool_size(&mut system, &router), 2, "retry within action_interval must still create lower_bound routees");
}
