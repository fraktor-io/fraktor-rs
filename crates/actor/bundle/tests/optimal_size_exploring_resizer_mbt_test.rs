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

//! Replays the named runs of `../kernel/specs/interface/optimal_size_exploring_resizer_contract.qnt` (#1693)
//! against a real `ActorSystem` + `RoundRobinPool` + `DefaultOptimalSizeExploringResizer`.

use core::time::Duration;
use std::sync::{
  atomic::{AtomicU64, Ordering},
  Arc,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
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
use fraktor_actor_kernel::kernel::routing::OptimalSizeExploringResizer;
use fraktor_actor_kernel::kernel::routing::Routee;
use fraktor_actor_port::Clock;
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use serde::Deserialize;

#[derive(Debug, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
struct ObservedState {
  pool_size: usize,
  initialized: bool,
  head_alive: bool,
  has_check_time: bool,
  check_time: u64,
  in_streak: bool,
  streak_start: u64,
  perf_log_count: usize,
}

#[derive(Deserialize)]
struct Step {
  action: String,
  state: ObservedState,
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
struct Traces {
  normal_optimize_cycle_test: Vec<Step>,
  underutilization_downsize_test: Vec<Step>,
  stop_with_pending_resize_test: Vec<Step>,
  underutilized_then_full_no_log_test: Vec<Step>,
  optimize_clamps_to_upper_bound_test: Vec<Step>,
  full_then_underutilized_at_resize_test: Vec<Step>,
  initial_resize_fail_then_retry_test: Vec<Step>,
}

#[derive(Debug)]
struct Difference {
  action: String,
  model: ObservedState,
  actual: ObservedState,
}

struct ManualClock {
  secs: AtomicU64,
}

impl ManualClock {
  fn new(initial_secs: u64) -> Arc<Self> {
    Arc::new(Self { secs: AtomicU64::new(initial_secs) })
  }

  fn advance_secs(&self, delta: u64) {
    self.secs.fetch_add(delta, Ordering::SeqCst);
  }
}

impl Clock for ManualClock {
  fn monotonic(&self) -> Duration {
    Duration::from_secs(self.secs.load(Ordering::SeqCst))
  }
}

struct Worker;

impl Actor for Worker {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

struct Harness {
  system: ActorSystem,
  clock: Arc<ManualClock>,
  resizer: DefaultOptimalSizeExploringResizer,
  router: Option<ActorRef>,
  routees: Vec<Routee>,
  initialized: bool,
  message_counter: u64,
  perf_log_seeded: bool,
}

impl Harness {
  fn new() -> Self {
    let refusing_routee = DeploymentSection { dispatcher: "missing".to_string().into(), ..DeploymentSection::empty() };
    let deployer = Deployer::from_sections([("/parent/failing-pool/*".to_string(), refusing_routee)])
      .expect("valid deployment section");
    let system = ActorSystem::with_setup(
      "OptimalResizerMbt",
      Arc::new(ChannelBoundary::new()),
      ActorSystemSetup::empty().with_setup(deployer),
    );
    let clock = ManualClock::new(1);
    let section = OptimalSizeExploringResizerSection {
      lower_bound: 2.into(),
      upper_bound: 6.into(),
      action_interval: Duration::from_secs(5).into(),
      downsize_after_underutilized_for: Duration::from_secs(10).into(),
      chance_of_exploration: 0.0.into(),
      downsize_ratio: 3.0.into(),
      ..OptimalSizeExploringResizerSection::default()
    };
    let resizer = DefaultOptimalSizeExploringResizer::from_section(&section)
      .unwrap()
      .with_clock(Arc::clone(&clock) as Arc<dyn Clock>);
    Self {
      system,
      clock,
      resizer,
      router: None,
      routees: Vec::new(),
      initialized: false,
      message_counter: 1,
      perf_log_seeded: false,
    }
  }

  fn apply(&mut self, action: &str) {
    match action {
      | "init" => {},
      | "initialResizeFail" => {
        // Parent passes `verify_configuration`; `/parent/failing-pool/*` fails inside
        // `try_spawn_pool_routee` AFTER `try_report_message_count`, exercising
        // `restore_exploring_record` in `executor/routing.rs:initial_resize`.
        let parent = self.system.actor_of_named(Props::new(|| Worker), "parent").unwrap();
        self.system.run_until_idle();
        let pool = RouterConfig::new(PoolKind::RoundRobin, 0).with_resizer(self.resizer.clone());
        let result = self.system.downgrade().try_spawn_child(
          &parent,
          Props::new(|| Worker).with_router(pool),
          Some("failing-pool"),
          SupervisorStrategy::stopping_strategy(),
        );
        self.system.run_until_idle();
        match result {
          | Err(_) => {},
          | Ok(failed_router) => {
            assert!(self.system.is_actor_terminated(&failed_router), "refused pool must terminate on routee failure");
          },
        }
        self.router = None;
        self.routees.clear();
        self.initialized = false;
      },
      | "initialResizeSucceed" => {
        let router = self.system.actor_of(
          Props::new(|| Worker)
            .with_router(RouterConfig::new(PoolKind::RoundRobin, 0).with_resizer(self.resizer.clone())),
        );
        self.routees = fetch_routees(&mut self.system, &router);
        self.router = Some(router);
        self.initialized = true;
      },
      | "tick" => {
        self.clock.advance_secs(6);
      },
      | "sendMessage" => {
        if let Some(router) = &self.router {
          if !self.system.is_actor_terminated(router) {
            self.message_counter += 1;
            router.tell(1_u32, self.system.dead_letters());
          }
        }
      },
      | "reportUnderutilized" => {
        if let Some(router) = &self.router {
          if !self.system.is_actor_terminated(router) {
            let dl = self.system.dead_letters();
            let busy_count = self.routees.len().saturating_sub(1);
            for routee in self.routees.iter().take(busy_count) {
              send_one(routee, &dl);
            }
            self.resizer.report_message_count(&self.routees, self.message_counter).unwrap();
          }
        }
      },
      | "reportFullyUtilized" => {
        if let Some(router) = &self.router {
          if !self.system.is_actor_terminated(router) {
            let dl = self.system.dead_letters();
            self.system.run_until_idle();
            for routee in &self.routees {
              send_one(routee, &dl);
            }
            self.message_counter += 3;
            let had_log = !self.resizer.performance_log().is_empty();
            self.resizer.report_message_count(&self.routees, self.message_counter).unwrap();
            let has_log = !self.resizer.performance_log().is_empty();
            if !had_log && has_log && !self.perf_log_seeded {
              // Seed the optimal size entry (upperBound + 2 = 8) faster than current size,
              // matching the spec's optimalSize = 8 target.
              let mut log = self.resizer.performance_log();
              log.insert(8, Duration::from_nanos(1));
              self.resizer.set_performance_log(log);
              self.perf_log_seeded = true;
            }
            self.system.run_until_idle();
          }
        }
      },
      | "handleResizeOptimize" => {
        if let Some(router) = self.router.clone() {
          if !self.system.is_actor_terminated(&router) {
            // If not in an underutilization streak, keep all routees busy so
            // `try_report_message_count` inside `ResizablePoolActor` observes full utilization
            // before calling `resize`.
            if self.resizer.record().underutilization_streak().is_none() {
              let dl = self.system.dead_letters();
              for routee in &self.routees {
                send_one(routee, &dl);
              }
            }
            self.system.run_until_idle();
            self.routees = fetch_routees(&mut self.system, &router);
          }
        }
      },
      | "handleResizeUnderutilized" => {
        if let Some(router) = self.router.clone() {
          if !self.system.is_actor_terminated(&router) {
            // Leave routees underutilized (only the single routed message from sendMessage is
            // queued) so `try_report_message_count` starts an underutilization streak and `resize`
            // returns 0.
            self.system.run_until_idle();
            self.routees = fetch_routees(&mut self.system, &router);
          }
        }
      },
      | "stopPool" => {
        if let Some(router) = self.router.clone() {
          self.system.stop(&router);
          self.system.run_until_idle();
        }
      },
      | other => panic!("unknown action: {other}"),
    }
  }

  fn check_step(&mut self, step: &Step) -> Result<(), Difference> {
    self.apply(&step.action);
    let actual = self.observe();
    // Compare streak_start only when in_streak is true (spec keeps stale streakStart when cleared).
    let expected = ObservedState {
      streak_start: if step.state.in_streak { step.state.streak_start } else { 0 },
      perf_log_count: usize::from(step.state.perf_log_count > 0),
      ..step.state
    };
    if actual != expected {
      return Err(Difference { action: step.action.clone(), model: expected, actual });
    }
    Ok(())
  }

  fn observe(&self) -> ObservedState {
    let record = self.resizer.record();
    let streak = record.underutilization_streak();
    let raw_log_len = self.resizer.performance_log().len();
    let perf_log_count = if self.perf_log_seeded {
      // One synthetic optimalSize=8 entry was added alongside the real entry;
      // the spec tracks perfLogCount as the count of recorded samples (1 in our runs).
      usize::from(raw_log_len > 0)
    } else {
      raw_log_len
    };
    let head_alive = self.router.as_ref().is_none_or(|r| !self.system.is_actor_terminated(r));
    ObservedState {
      pool_size: self.routees.len(),
      initialized: self.initialized,
      head_alive,
      has_check_time: record.check_time().is_some(),
      check_time: record.check_time().map_or(0, |d| d.as_secs()),
      in_streak: streak.is_some(),
      streak_start: streak.map_or(0, |s| s.start().as_secs()),
      perf_log_count,
    }
  }
}

fn fetch_routees(system: &mut ActorSystem, router: &ActorRef) -> Vec<Routee> {
  let ask = router.ask(GetRoutees);
  system.run_until_idle();
  let reply = ask
    .try_await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(1)))
    .expect("router answers GetRoutees");
  reply.downcast_ref::<Routees>().expect("Routees reply").routees().to_vec()
}

fn send_one(routee: &Routee, dead_letters: &ActorRef) {
  if let Routee::ActorRef(actor_ref) = routee {
    actor_ref.tell(1_u32, dead_letters.clone());
  }
}

fn traces(json: &str) -> Traces {
  itf::from_str(json).expect("valid trace fixture")
}

fn replay_all(steps: &[Step]) -> Vec<Difference> {
  assert!(!steps.is_empty(), "trace fixture has steps");
  let mut harness = Harness::new();
  let mut diffs = Vec::new();
  for step in steps {
    if let Err(diff) = harness.check_step(step) {
      diffs.push(diff);
    }
  }
  diffs
}

fn replay(steps: &[Step]) -> Result<(), Difference> {
  let mut diffs = replay_all(steps);
  if diffs.is_empty() {
    Ok(())
  } else {
    Err(diffs.remove(0))
  }
}

#[test]
fn optimal_size_exploring_resizer_replays_the_runs() {
  let traces = traces(include_str!("optimal_size_exploring_resizer_traces.json"));
  replay(&traces.normal_optimize_cycle_test).expect("normalOptimizeCycleTest");
  replay(&traces.underutilization_downsize_test).expect("underutilizationDownsizeTest");
  replay(&traces.stop_with_pending_resize_test).expect("stopWithPendingResizeTest");
  replay(&traces.underutilized_then_full_no_log_test).expect("underutilizedThenFullNoLogTest");
  replay(&traces.optimize_clamps_to_upper_bound_test).expect("optimizeClampsToUpperBoundTest");
  replay(&traces.full_then_underutilized_at_resize_test).expect("fullThenUnderutilizedAtResizeTest");
  replay(&traces.initial_resize_fail_then_retry_test).expect("initialResizeFailThenRetryTest");
}

#[test]
fn optimal_size_exploring_resizer_rejects_skip_report_before_resize() {
  let traces = traces(include_str!("optimal_size_exploring_resizer_skip_report_before_resize_traces.json"));
  let diff = replay(&traces.normal_optimize_cycle_test).unwrap_err();
  assert_eq!(diff.action, "handleResizeOptimize");
  assert_eq!((diff.model.check_time, diff.actual.check_time), (7, 13));
  let diff = replay(&traces.full_then_underutilized_at_resize_test).unwrap_err();
  assert_eq!(diff.action, "handleResizeUnderutilized");
  assert_eq!((diff.model.pool_size, diff.actual.pool_size), (5, 2));
}

#[test]
fn optimal_size_exploring_resizer_rejects_record_on_single_full_check() {
  let traces = traces(include_str!("optimal_size_exploring_resizer_record_on_single_full_check_traces.json"));
  let diff = replay(&traces.underutilized_then_full_no_log_test).unwrap_err();
  assert_eq!(diff.action, "reportFullyUtilized");
  assert_eq!((diff.model.perf_log_count, diff.actual.perf_log_count), (1, 0));
}

#[test]
fn optimal_size_exploring_resizer_rejects_reset_streak_start() {
  let traces = traces(include_str!("optimal_size_exploring_resizer_reset_streak_start_traces.json"));
  let diff = replay(&traces.underutilization_downsize_test).unwrap_err();
  assert_eq!(diff.action, "reportUnderutilized");
  assert_eq!((diff.model.streak_start, diff.actual.streak_start), (7, 1));
}

#[test]
fn optimal_size_exploring_resizer_rejects_downsize_can_grow() {
  let traces = traces(include_str!("optimal_size_exploring_resizer_downsize_can_grow_traces.json"));
  let diff = replay(&traces.underutilization_downsize_test).unwrap_err();
  assert_eq!(diff.action, "handleResizeOptimize");
  assert_eq!((diff.model.pool_size, diff.actual.pool_size), (3, 2));
}

#[test]
fn optimal_size_exploring_resizer_rejects_no_clamp() {
  let traces = traces(include_str!("optimal_size_exploring_resizer_no_clamp_traces.json"));
  let diff = replay(&traces.optimize_clamps_to_upper_bound_test).unwrap_err();
  assert_eq!(diff.action, "handleResizeOptimize");
  assert_eq!((diff.model.pool_size, diff.actual.pool_size), (7, 6));
}

#[test]
fn optimal_size_exploring_resizer_rejects_wrong_optimize_step() {
  let traces = traces(include_str!("optimal_size_exploring_resizer_wrong_optimize_step_traces.json"));
  let diff = replay(&traces.normal_optimize_cycle_test).unwrap_err();
  assert_eq!(diff.action, "handleResizeOptimize");
  assert_eq!((diff.model.pool_size, diff.actual.pool_size), (6, 5));
}

#[test]
fn optimal_size_exploring_resizer_rejects_no_restore_on_initial_resize_failure() {
  let traces = traces(include_str!("optimal_size_exploring_resizer_no_restore_on_initial_resize_failure_traces.json"));
  let diffs = replay_all(&traces.initial_resize_fail_then_retry_test);
  let fail_diff = diffs.first().expect("initialResizeFail must diverge");
  assert_eq!(fail_diff.action, "initialResizeFail");
  assert_eq!((fail_diff.model.has_check_time, fail_diff.actual.has_check_time), (true, false));
  let retry_diff =
    diffs.iter().find(|d| d.action == "initialResizeSucceed").expect("initialResizeSucceed must diverge");
  assert_eq!((retry_diff.model.pool_size, retry_diff.actual.pool_size), (0, 2));
}
