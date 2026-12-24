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
//! `actor-tests/src/test/scala/org/apache/pekko/routing/MetricsBasedResizerSpec.scala`.

use core::time::Duration;
use std::{
  collections as alloc_or_std,
  sync::{
    atomic::{AtomicU64, AtomicUsize, Ordering},
    Arc,
  },
};

use alloc_or_std::BTreeMap;
use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::deploy::OptimalSizeExploringResizerSection;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::routing::management::GetRoutees;
use fraktor_actor_kernel::kernel::routing::management::Routees;
use fraktor_actor_kernel::kernel::routing::router_config::PoolKind;
use fraktor_actor_kernel::kernel::routing::router_config::RouterConfig;
use fraktor_actor_kernel::kernel::routing::DefaultOptimalSizeExploringResizer;
use fraktor_actor_kernel::kernel::routing::OptimalSizeExploringResizer;
use fraktor_actor_kernel::kernel::routing::ResizeRecord;
use fraktor_actor_kernel::kernel::routing::Resizer;
use fraktor_actor_kernel::kernel::routing::Routee;
use fraktor_actor_kernel::kernel::routing::UnderUtilizationStreak;
use fraktor_actor_port::Clock;
use fraktor_testkit::test_kit_extension::TestTimeFactor;

struct ManualClock {
  nanos: AtomicU64,
}

impl ManualClock {
  fn new(initial: Duration) -> Arc<Self> {
    Arc::new(Self { nanos: AtomicU64::new(initial.as_nanos() as u64) })
  }

  fn advance(&self, delta: Duration) {
    self.nanos.fetch_add(delta.as_nanos() as u64, Ordering::SeqCst);
  }
}

impl Clock for ManualClock {
  fn monotonic(&self) -> Duration {
    Duration::from_nanos(self.nanos.load(Ordering::SeqCst))
  }
}

#[derive(Clone, Default)]
struct Latch(Arc<AtomicUsize>);

impl Latch {
  fn count(&self) -> usize {
    self.0.load(Ordering::SeqCst)
  }
}

struct TestActor;

impl Actor for TestActor {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(latch) = message.downcast_ref::<Latch>() {
      latch.0.fetch_add(1, Ordering::SeqCst);
    }
    Ok(())
  }
}

fn system() -> ActorSystem {
  ActorSystem::new("MetricsBasedResizerSpec", Arc::new(ChannelBoundary::new()))
}

fn make_routee(system: &mut ActorSystem) -> Routee {
  Routee::ActorRef(system.actor_of(Props::new(|| TestActor)))
}

fn make_routees(system: &mut ActorSystem, count: usize) -> Vec<Routee> {
  let routees: Vec<Routee> = (0..count).map(|_| make_routee(system)).collect();
  system.run_until_idle();
  routees
}

fn send_to(routee: &Routee, dead_letters: &ActorRef) {
  if let Routee::ActorRef(actor_ref) = routee {
    actor_ref.tell(1_u32, dead_letters.clone());
  }
}

fn section_defaults_for_code() -> OptimalSizeExploringResizerSection {
  OptimalSizeExploringResizerSection { upper_bound: 30.into(), ..OptimalSizeExploringResizerSection::default() }
}

fn pool_size(system: &mut ActorSystem, router: &ActorRef) -> usize {
  let ask = router.ask(GetRoutees);
  system.run_until_idle();
  let reply =
    ask.try_await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(1))).expect("the router answers");
  reply.downcast_ref::<Routees>().expect("the reply is Routees").routees().len()
}

// --- "MetricsBasedResizer isTimeForResize" ---

#[test]
fn is_time_for_resize_be_true_with_empty_history() {
  let clock = ManualClock::new(Duration::from_secs(100));
  let resizer = DefaultOptimalSizeExploringResizer::defaults().with_clock(clock);
  resizer.set_record(ResizeRecord::default().with_check_time(None));
  assert!(resizer.is_time_for_resize(0).unwrap());
}

#[test]
fn is_time_for_resize_be_false_if_last_resize_is_too_close_within_action_interval() {
  let clock = ManualClock::new(Duration::from_secs(100));
  let resizer = DefaultOptimalSizeExploringResizer::from_section(&OptimalSizeExploringResizerSection {
    action_interval: Duration::from_secs(10).into(),
    ..section_defaults_for_code()
  })
  .unwrap()
  .with_clock(Arc::clone(&clock) as Arc<dyn Clock>);
  resizer.set_record(ResizeRecord::default().with_check_time(Some(Duration::from_secs(92))));
  assert!(!resizer.is_time_for_resize(100).unwrap());
}

#[test]
fn is_time_for_resize_be_true_if_last_resize_is_before_action_interval_ago() {
  let clock = ManualClock::new(Duration::from_secs(100));
  let resizer = DefaultOptimalSizeExploringResizer::from_section(&OptimalSizeExploringResizerSection {
    action_interval: Duration::from_secs(10).into(),
    ..section_defaults_for_code()
  })
  .unwrap()
  .with_clock(Arc::clone(&clock) as Arc<dyn Clock>);
  resizer.set_record(ResizeRecord::default().with_check_time(Some(Duration::from_secs(89))));
  assert!(resizer.is_time_for_resize(100).unwrap());
}

// --- "MetricsBasedResizer reportMessageCount" ---

#[test]
fn report_message_count_record_last_message_counter_correctly() {
  let mut sys = system();
  let clock = ManualClock::new(Duration::from_secs(10));
  let resizer = DefaultOptimalSizeExploringResizer::defaults().with_clock(clock);
  let routees = make_routees(&mut sys, 1);
  resizer.report_message_count(&routees, 3).unwrap();
  assert_eq!(resizer.record().message_count(), 3);
}

#[test]
fn report_message_count_record_last_total_queue_length_correctly() {
  let mut sys = system();
  let clock = ManualClock::new(Duration::from_secs(10));
  let resizer = DefaultOptimalSizeExploringResizer::defaults().with_clock(clock);
  let routees = make_routees(&mut sys, 2);
  let dl = sys.dead_letters();

  resizer.report_message_count(&routees, 0).unwrap();
  assert_eq!(resizer.record().total_queue_length(), 0);

  send_to(&routees[0], &dl);
  send_to(&routees[1], &dl);
  send_to(&routees[0], &dl);

  resizer.report_message_count(&routees, 3).unwrap();
  assert_eq!(resizer.record().total_queue_length(), 3);
}

#[test]
fn report_message_count_start_an_underutilization_streak_when_not_fully_utilized() {
  let mut sys = system();
  let clock = ManualClock::new(Duration::from_secs(50));
  let resizer = DefaultOptimalSizeExploringResizer::defaults().with_clock(Arc::clone(&clock) as Arc<dyn Clock>);
  let routees = make_routees(&mut sys, 2);

  resizer.report_message_count(&routees, 0).unwrap();
  let streak = resizer.record().underutilization_streak().expect("underutilization streak started");
  assert_eq!(streak.start(), Duration::from_secs(50));
}

#[test]
fn report_message_count_stop_an_underutilization_streak_when_fully_utilized() {
  let mut sys = system();
  let clock = ManualClock::new(Duration::from_secs(7200));
  let resizer = DefaultOptimalSizeExploringResizer::defaults().with_clock(Arc::clone(&clock) as Arc<dyn Clock>);
  resizer.set_record(
    ResizeRecord::default()
      .with_underutilization_streak(Some(UnderUtilizationStreak::new(Duration::from_secs(3600), 1))),
  );
  let routees = make_routees(&mut sys, 2);
  let dl = sys.dead_letters();
  send_to(&routees[0], &dl);
  send_to(&routees[1], &dl);

  resizer.report_message_count(&routees, 2).unwrap();
  assert_eq!(resizer.record().underutilization_streak(), None);
}

#[test]
fn report_message_count_leave_underutilization_streak_start_unchanged_when_not_fully_utilized() {
  let mut sys = system();
  let start = Duration::from_secs(3600);
  let clock = ManualClock::new(Duration::from_secs(7200));
  let resizer = DefaultOptimalSizeExploringResizer::defaults().with_clock(Arc::clone(&clock) as Arc<dyn Clock>);
  resizer.set_record(ResizeRecord::default().with_underutilization_streak(Some(UnderUtilizationStreak::new(start, 1))));
  let routees = make_routees(&mut sys, 2);

  resizer.report_message_count(&routees, 0).unwrap();
  assert_eq!(resizer.record().underutilization_streak().unwrap().start(), start);
}

#[test]
fn report_message_count_leave_underutilization_streak_highest_utilization_unchanged_if_lower() {
  let mut sys = system();
  let clock = ManualClock::new(Duration::from_secs(100));
  let resizer = DefaultOptimalSizeExploringResizer::defaults().with_clock(Arc::clone(&clock) as Arc<dyn Clock>);
  resizer.set_record(
    ResizeRecord::default()
      .with_underutilization_streak(Some(UnderUtilizationStreak::new(Duration::from_secs(100), 2))),
  );
  let routees = make_routees(&mut sys, 2);
  let dl = sys.dead_letters();
  send_to(&routees[0], &dl);

  resizer.report_message_count(&routees, 1).unwrap();
  assert_eq!(resizer.record().underutilization_streak().unwrap().highest_utilization(), 2);
}

#[test]
fn report_message_count_update_underutilization_streak_highest_utilization_if_higher() {
  let mut sys = system();
  let clock = ManualClock::new(Duration::from_secs(100));
  let resizer = DefaultOptimalSizeExploringResizer::defaults().with_clock(Arc::clone(&clock) as Arc<dyn Clock>);
  resizer.set_record(
    ResizeRecord::default()
      .with_underutilization_streak(Some(UnderUtilizationStreak::new(Duration::from_secs(100), 1))),
  );
  let routees = make_routees(&mut sys, 3);
  let dl = sys.dead_letters();
  send_to(&routees[0], &dl);
  send_to(&routees[1], &dl);

  resizer.report_message_count(&routees, 2).unwrap();
  assert_eq!(resizer.record().underutilization_streak().unwrap().highest_utilization(), 2);
}

#[test]
fn report_message_count_not_record_performance_log_when_not_fully_utilized_in_two_consecutive_checks() {
  let mut sys = system();
  let clock = ManualClock::new(Duration::from_secs(100));
  let resizer = DefaultOptimalSizeExploringResizer::defaults().with_clock(Arc::clone(&clock) as Arc<dyn Clock>);
  let routees = make_routees(&mut sys, 2);
  let dl = sys.dead_letters();

  resizer.report_message_count(&routees, 0).unwrap();
  send_to(&routees[0], &dl);
  send_to(&routees[1], &dl);
  clock.advance(Duration::from_millis(100));
  resizer.report_message_count(&routees, 2).unwrap();

  assert!(resizer.performance_log().is_empty());
}

#[test]
fn report_message_count_not_record_performance_log_when_no_message_is_processed() {
  let mut sys = system();
  let clock = ManualClock::new(Duration::from_secs(100));
  let resizer = DefaultOptimalSizeExploringResizer::defaults().with_clock(Arc::clone(&clock) as Arc<dyn Clock>);
  resizer.set_record(ResizeRecord::new(None, 2, 2, Some(Duration::from_secs(100))));
  let routees = make_routees(&mut sys, 2);
  let dl = sys.dead_letters();
  send_to(&routees[0], &dl);
  send_to(&routees[1], &dl);

  clock.advance(Duration::from_millis(100));
  resizer.report_message_count(&routees, 2).unwrap();

  assert!(resizer.performance_log().is_empty());
}

#[test]
fn report_message_count_record_performance_log_with_correct_pool_size() {
  let mut sys = system();
  let clock = ManualClock::new(Duration::from_secs(100));
  let resizer = DefaultOptimalSizeExploringResizer::defaults().with_clock(Arc::clone(&clock) as Arc<dyn Clock>);
  let routees = make_routees(&mut sys, 2);
  let dl = sys.dead_letters();

  // First check: 4 queued across 2 routees (fully utilized).
  send_to(&routees[0], &dl);
  send_to(&routees[1], &dl);
  send_to(&routees[0], &dl);
  send_to(&routees[1], &dl);
  resizer.report_message_count(&routees, 4).unwrap();

  // Process messages and keep both routees busy with 2 remaining (2 processed).
  sys.run_until_idle();
  send_to(&routees[0], &dl);
  send_to(&routees[1], &dl);
  clock.advance(Duration::from_millis(200));
  resizer.report_message_count(&routees, 4).unwrap();

  assert!(resizer.performance_log().contains_key(&2));
}

#[test]
fn report_message_count_record_performance_log_with_correct_process_speed() {
  let mut sys = system();
  let clock = ManualClock::new(Duration::from_secs(100));
  let resizer = DefaultOptimalSizeExploringResizer::defaults().with_clock(Arc::clone(&clock) as Arc<dyn Clock>);
  let routees = make_routees(&mut sys, 2);
  let dl = sys.dead_letters();

  send_to(&routees[0], &dl);
  send_to(&routees[1], &dl);
  send_to(&routees[0], &dl);
  send_to(&routees[1], &dl);
  resizer.report_message_count(&routees, 4).unwrap();

  // 2 messages processed over 300ms => 150ms per message.
  sys.run_until_idle();
  send_to(&routees[0], &dl);
  send_to(&routees[1], &dl);
  clock.advance(Duration::from_millis(300));
  resizer.report_message_count(&routees, 4).unwrap();

  assert_eq!(resizer.performance_log().get(&2), Some(&Duration::from_millis(150)));
}

#[test]
fn report_message_count_update_old_performance_log_entry_with_updated_speed() {
  let mut sys = system();
  let clock = ManualClock::new(Duration::from_secs(100));
  let resizer = DefaultOptimalSizeExploringResizer::from_section(&OptimalSizeExploringResizerSection {
    weight_of_latest_metric: 0.5.into(),
    ..section_defaults_for_code()
  })
  .unwrap()
  .with_clock(Arc::clone(&clock) as Arc<dyn Clock>);

  let mut log = BTreeMap::new();
  log.insert(2, Duration::from_millis(50));
  resizer.set_performance_log(log);

  let routees = make_routees(&mut sys, 2);
  let dl = sys.dead_letters();

  send_to(&routees[0], &dl);
  send_to(&routees[1], &dl);
  send_to(&routees[0], &dl);
  send_to(&routees[1], &dl);
  resizer.report_message_count(&routees, 4).unwrap();

  // 2 messages processed over 300ms => new speed 150ms; EWMA(50ms, 150ms, 0.5) = 100ms.
  sys.run_until_idle();
  send_to(&routees[0], &dl);
  send_to(&routees[1], &dl);
  clock.advance(Duration::from_millis(300));
  resizer.report_message_count(&routees, 4).unwrap();

  assert_eq!(resizer.performance_log().get(&2), Some(&Duration::from_millis(100)));
}

// --- "MetricsBasedResizer resize" ---

#[test]
fn resize_downsize_to_close_to_highest_retention_when_streak_started_downsize_after_underutilized_for() {
  let mut sys = system();
  let clock = ManualClock::new(Duration::from_secs(100 * 3600));
  let resizer = DefaultOptimalSizeExploringResizer::from_section(&OptimalSizeExploringResizerSection {
    downsize_after_underutilized_for: (Duration::from_secs(72 * 3600)).into(),
    downsize_ratio: 0.5.into(),
    ..section_defaults_for_code()
  })
  .unwrap()
  .with_clock(Arc::clone(&clock) as Arc<dyn Clock>);

  let streak_start = Duration::from_secs((100 - 73) * 3600);
  resizer.set_record(
    ResizeRecord::default().with_underutilization_streak(Some(UnderUtilizationStreak::new(streak_start, 8))),
  );
  let routees = make_routees(&mut sys, 20);
  assert_eq!(resizer.resize(&routees).unwrap(), 4 - 20);
}

#[test]
fn resize_does_not_downsize_on_empty_history() {
  let mut sys = system();
  let resizer = DefaultOptimalSizeExploringResizer::defaults();
  let routees = make_routees(&mut sys, 10);
  assert_eq!(resizer.resize(&routees).unwrap(), 0);
}

#[test]
fn resize_always_go_to_lower_bound_if_below_it() {
  let mut sys = system();
  let resizer = DefaultOptimalSizeExploringResizer::from_section(&OptimalSizeExploringResizerSection {
    lower_bound: 50.into(),
    upper_bound: 100.into(),
    ..section_defaults_for_code()
  })
  .unwrap();
  let routees = make_routees(&mut sys, 20);
  assert_eq!(resizer.resize(&routees).unwrap(), 30);
}

#[test]
fn resize_always_go_to_upper_bound_if_above_it() {
  let mut sys = system();
  let resizer = DefaultOptimalSizeExploringResizer::from_section(&OptimalSizeExploringResizerSection {
    upper_bound: 50.into(),
    ..section_defaults_for_code()
  })
  .unwrap();
  let routees = make_routees(&mut sys, 80);
  assert_eq!(resizer.resize(&routees).unwrap(), -30);
}

#[test]
fn resize_explore_when_performance_log_present_within_explore_step_size() {
  let mut sys = system();
  let resizer = DefaultOptimalSizeExploringResizer::from_section(&OptimalSizeExploringResizerSection {
    explore_step_size: 0.3.into(),
    chance_of_exploration: 1.0.into(),
    ..section_defaults_for_code()
  })
  .unwrap();
  let mut log = BTreeMap::new();
  log.insert(11, Duration::from_millis(1));
  log.insert(13, Duration::from_millis(1));
  log.insert(12, Duration::from_millis(3));
  resizer.set_performance_log(log);

  let routees = make_routees(&mut sys, 10);
  for _ in 0..100 {
    let change = resizer.resize(&routees).unwrap();
    assert!(change.abs() >= 1 && change.abs() <= 3, "explore change out of bounds: {change}");
  }
}

// --- "MetricsBasedResizer optimize" ---

#[test]
fn optimize_towards_the_fastest_pool_size() {
  let mut sys = system();
  let resizer = DefaultOptimalSizeExploringResizer::from_section(&OptimalSizeExploringResizerSection {
    chance_of_exploration: 0.0.into(),
    ..section_defaults_for_code()
  })
  .unwrap();
  let mut log = BTreeMap::new();
  log.insert(7, Duration::from_millis(5));
  log.insert(10, Duration::from_millis(3));
  log.insert(11, Duration::from_millis(2));
  log.insert(12, Duration::from_millis(4));
  resizer.set_performance_log(log);

  assert_eq!(resizer.resize(&make_routees(&mut sys, 10)).unwrap(), 1);
  assert_eq!(resizer.resize(&make_routees(&mut sys, 12)).unwrap(), -1);
  assert_eq!(resizer.resize(&make_routees(&mut sys, 7)).unwrap(), 2);
}

#[test]
fn optimize_ignore_further_away_sample_data_when_optimizing() {
  let mut sys = system();
  let resizer = DefaultOptimalSizeExploringResizer::from_section(&OptimalSizeExploringResizerSection {
    chance_of_exploration: 0.0.into(),
    optimization_range: 4.into(),
    ..section_defaults_for_code()
  })
  .unwrap();
  let mut log = BTreeMap::new();
  log.insert(7, Duration::from_millis(5));
  log.insert(8, Duration::from_millis(2));
  log.insert(10, Duration::from_millis(3));
  log.insert(11, Duration::from_millis(4));
  log.insert(12, Duration::from_millis(3));
  log.insert(13, Duration::from_millis(1));
  resizer.set_performance_log(log);

  assert_eq!(resizer.resize(&make_routees(&mut sys, 10)).unwrap(), -1);
}

// --- "MetricsBasedResizer" ---

#[test]
fn metrics_based_resizer_start_with_lowerbound_pool_size() {
  let mut sys = system();
  let resizer = DefaultOptimalSizeExploringResizer::from_section(&OptimalSizeExploringResizerSection {
    lower_bound: 2.into(),
    ..section_defaults_for_code()
  })
  .unwrap();
  let router = sys.actor_of(
    Props::new(|| TestActor).with_router(RouterConfig::new(PoolKind::RoundRobin, 0).with_resizer(resizer.clone())),
  );
  let latch = Latch::default();
  router.tell(latch.clone(), sys.dead_letters());
  sys.run_until_idle();
  assert_eq!(latch.count(), 1);
  assert_eq!(pool_size(&mut sys, &router), resizer.lower_bound() as usize);
}
