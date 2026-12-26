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

//! Replays `../kernel/specs/interface/optimal_resizer_stop_exploring_contract.qnt` (#1472) against a real
//! `ActorSystem`, `RoundRobinPool` and `DefaultOptimalSizeExploringResizer`
//! driven by a manual clock and a seeded performance log.

use std::{
  collections::BTreeMap,
  sync::{
    atomic::{AtomicU64, Ordering},
    Arc,
  },
  time::Duration,
};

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
use fraktor_actor_kernel::kernel::routing::Routee;
use fraktor_actor_port::Clock;
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use serde::Deserialize;

#[derive(Debug, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
struct Settings {
  lower_bound: u32,
  upper_bound: u32,
  chance_of_scaling_down_when_full_permille: i64,
  action_interval_secs: u64,
  num_of_adjacent_sizes_to_consider_during_optimization: u32,
  explore_step_size_permille: i64,
  downsize_ratio_permille: i64,
  downsize_after_underutilized_for_secs: u64,
  exploration_probability_permille: i64,
  weight_of_latest_metric_permille: i64,
}

impl Settings {
  fn of(resizer: &DefaultOptimalSizeExploringResizer) -> Self {
    Self {
      lower_bound: resizer.lower_bound(),
      upper_bound: resizer.upper_bound(),
      chance_of_scaling_down_when_full_permille: permille(resizer.chance_of_scaling_down_when_full()),
      action_interval_secs: resizer.action_interval().as_secs(),
      num_of_adjacent_sizes_to_consider_during_optimization: resizer
        .num_of_adjacent_sizes_to_consider_during_optimization(),
      explore_step_size_permille: permille(resizer.explore_step_size()),
      downsize_ratio_permille: permille(resizer.downsize_ratio()),
      downsize_after_underutilized_for_secs: resizer.downsize_after_underutilized_for().as_secs(),
      exploration_probability_permille: permille(resizer.exploration_probability()),
      weight_of_latest_metric_permille: permille(resizer.weight_of_latest_metric()),
    }
  }
}

#[derive(Debug, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
struct Observation {
  settings: Settings,
  pool_size: usize,
  stop_exploring: bool,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
enum Action {
  CreateDefaults,
  CreateExploring,
  StartPool,
  SeedMeasurements,
  StopExploringNow,
  ResumeExploring,
  WaitInterval,
  WaitSecond,
  Tick,
  WaitDownsizeWindow,
  ResizeBusy,
  ReportIdle,
  ResizeIdle,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Step {
  action: Action,
  settings: Settings,
  pool_size: usize,
  stop_exploring: bool,
}

impl Step {
  fn split(self) -> (Action, Observation) {
    let Self { action, settings, pool_size, stop_exploring } = self;
    (action, Observation { settings, pool_size, stop_exploring })
  }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Traces {
  #[serde(default)]
  default_resizer_test: Vec<Step>,
  #[serde(default)]
  stop_and_resume_exploring_test: Vec<Step>,
}

#[derive(Debug)]
struct Diverged {
  index: usize,
  action: Action,
  model: Observation,
  actual: Observation,
}

struct ManualClock {
  secs: AtomicU64,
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
  resizer: Option<DefaultOptimalSizeExploringResizer>,
  router: Option<ActorRef>,
  routees: Vec<Routee>,
  message_counter: u64,
}

impl Harness {
  fn new() -> Self {
    Self {
      system: ActorSystem::new("OptimalResizerStopExploringMbt", Arc::new(ChannelBoundary::new())),
      clock: Arc::new(ManualClock { secs: AtomicU64::new(1) }),
      resizer: None,
      router: None,
      routees: Vec::new(),
      message_counter: 1,
    }
  }

  fn resizer(&self) -> &DefaultOptimalSizeExploringResizer {
    self.resizer.as_ref().expect("the run creates the resizer first")
  }

  fn router(&self) -> &ActorRef {
    self.router.as_ref().expect("the pool has started")
  }

  fn advance(&self, secs: u64) {
    self.clock.secs.fetch_add(secs, Ordering::SeqCst);
  }

  fn send_to_pool(&mut self) {
    self.message_counter += 1;
    self.router().tell(1_u32, self.system.dead_letters());
  }

  fn refresh_routees(&mut self) {
    let ask = self.router().ask(GetRoutees);
    self.system.run_until_idle();
    let reply = ask
      .try_await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(1)))
      .expect("the router answers GetRoutees");
    self.routees = reply.downcast_ref::<Routees>().expect("a Routees reply").routees().to_vec();
  }

  fn keep_busy(&self, count: usize) {
    let dead_letters = self.system.dead_letters();
    for routee in self.routees.iter().take(count) {
      if let Routee::ActorRef(actor_ref) = routee {
        actor_ref.tell(1_u32, dead_letters.clone());
      }
    }
  }

  fn apply(&mut self, action: Action, model: &Settings) {
    let clock = Arc::clone(&self.clock) as Arc<dyn Clock>;
    match action {
      | Action::CreateDefaults => {
        self.resizer = Some(DefaultOptimalSizeExploringResizer::defaults().with_clock(clock));
      },
      | Action::CreateExploring => {
        let resizer = DefaultOptimalSizeExploringResizer::from_section(&exploring_section()).expect("valid section");
        self.resizer = Some(resizer.with_clock(clock));
      },
      | Action::StartPool => {
        let pool = RouterConfig::new(PoolKind::RoundRobin, 0).with_resizer(self.resizer().clone());
        self.router = Some(self.system.actor_of(Props::new(|| Worker).with_router(pool)));
        self.refresh_routees();
      },
      | Action::SeedMeasurements => {
        let fastest = i32::try_from(model.upper_bound + 10).expect("a pool size");
        self.resizer().set_performance_log(BTreeMap::from([(fastest, Duration::from_nanos(1))]));
      },
      | Action::StopExploringNow => self.resizer().set_stop_exploring(true),
      | Action::ResumeExploring => self.resizer().set_stop_exploring(false),
      | Action::WaitInterval => self.advance(model.action_interval_secs),
      | Action::WaitSecond => self.advance(1),
      | Action::Tick => self.advance(model.action_interval_secs + 1),
      | Action::WaitDownsizeWindow => self.advance(model.downsize_after_underutilized_for_secs + 1),
      | Action::ResizeBusy => {
        self.send_to_pool();
        self.keep_busy(self.routees.len());
        self.refresh_routees();
      },
      | Action::ReportIdle => {
        self.keep_busy(self.routees.len() - 1);
        self.resizer().report_message_count(&self.routees, self.message_counter).unwrap();
        self.system.run_until_idle();
      },
      | Action::ResizeIdle => {
        self.send_to_pool();
        self.refresh_routees();
      },
    }
  }

  fn observe(&self) -> Observation {
    let resizer = self.resizer();
    Observation {
      settings: Settings::of(resizer),
      pool_size: self.routees.len(),
      stop_exploring: resizer.stop_exploring(),
    }
  }
}

fn exploring_section() -> OptimalSizeExploringResizerSection {
  let defaults = DefaultOptimalSizeExploringResizer::defaults();
  OptimalSizeExploringResizerSection {
    lower_bound: defaults.lower_bound().into(),
    upper_bound: 8.into(),
    chance_of_ramping_down_when_full: 1.0.into(),
    action_interval: defaults.action_interval().into(),
    downsize_after_underutilized_for: defaults.downsize_after_underutilized_for().into(),
    optimization_range: defaults.num_of_adjacent_sizes_to_consider_during_optimization().into(),
    explore_step_size: defaults.explore_step_size().into(),
    chance_of_exploration: 1.0.into(),
    downsize_ratio: defaults.downsize_ratio().into(),
    weight_of_latest_metric: defaults.weight_of_latest_metric().into(),
    ..OptimalSizeExploringResizerSection::default()
  }
}

fn permille(value: f64) -> i64 {
  (value * 1000.0).round() as i64
}

fn traces(json: &str) -> Traces {
  itf::from_str(json).expect("a trace fixture")
}

fn replay(steps: Vec<Step>) -> Option<Diverged> {
  assert!(!steps.is_empty(), "the fixture holds the run");
  let mut harness = Harness::new();
  for (index, step) in steps.into_iter().enumerate() {
    let (action, model) = step.split();
    harness.apply(action, &model.settings);
    let actual = harness.observe();
    if actual != model {
      return Some(Diverged { index, action, model, actual });
    }
  }
  None
}

#[test]
fn replays_defaults_and_stop_exploring() {
  let traces = traces(include_str!("optimal_resizer_stop_exploring_traces.json"));
  if let Some(diverged) = replay(traces.default_resizer_test) {
    panic!("defaultResizerTest diverged: {diverged:?}");
  }
  if let Some(diverged) = replay(traces.stop_and_resume_exploring_test) {
    panic!("stopAndResumeExploringTest diverged: {diverged:?}");
  }
}

#[test]
fn rejects_explores_while_stopped() {
  let traces = traces(include_str!("optimal_resizer_stop_exploring_explores_while_stopped_traces.json"));
  let Diverged { index, action, model, actual } =
    replay(traces.stop_and_resume_exploring_test).expect("an exploration while stopped diverges");
  assert_eq!((index, action, model.pool_size, actual.pool_size), (5, Action::ResizeBusy, 1, 8));
}

#[test]
fn rejects_no_resume() {
  let traces = traces(include_str!("optimal_resizer_stop_exploring_no_resume_traces.json"));
  let Diverged { index, action, model, actual } =
    replay(traces.stop_and_resume_exploring_test).expect("a resumed resize that keeps optimizing diverges");
  assert_eq!((index, action, model.pool_size, actual.pool_size), (10, Action::ResizeBusy, 8, 7));
}

#[test]
fn rejects_default_upper_bound() {
  let traces = traces(include_str!("optimal_resizer_stop_exploring_default_upper_bound_traces.json"));
  let Diverged { index, action, model, actual } =
    replay(traces.default_resizer_test).expect("a changed default upper bound diverges");
  assert_eq!(
    (index, action, model.settings.upper_bound, actual.settings.upper_bound),
    (0, Action::CreateDefaults, 40, 30)
  );
}
