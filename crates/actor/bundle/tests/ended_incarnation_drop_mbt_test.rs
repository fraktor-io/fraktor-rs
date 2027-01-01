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

//! The drops of what an ended incarnation leaves behind (#3871), on a thread pool. Without a
//! failure catcher, and at a forced end, the test drives the system.
//!
//! Also replays `../kernel/specs/boundary/ended_incarnation_drop_boundary.qnt` against real systems.

mod support {
  mod ended_incarnation;
  mod replay_trail;
  mod stuck_scheduler;
  pub(super) use ended_incarnation::{Ending, Holder, Incarnation, Raised};
  pub(super) use replay_trail::{differences_after, Compared, Differences, Fields, Trail};
  pub(super) use stuck_scheduler::StuckScheduler;
}

use std::cell::RefCell;
use std::collections::BTreeSet;
use std::io;
use std::rc::Rc;
use std::sync::Arc;

use fraktor_actor_kernel::kernel::actor::scheduler::Scheduler;
use fraktor_actor_kernel::kernel::actor::setup::SchedulerSetup;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::runner::{run_test, Config, RunConfig};
use quint_connect::{Config as DriverConfig, Driver, Result as QuintResult, State, Step};
use serde::de::DeserializeOwned;
use serde::Deserialize;

use support::{
  differences_after, Compared, Differences, Ending, Fields, Holder, Incarnation, Raised, StuckScheduler, Trail,
};

const SPEC: &str = "../kernel/specs/boundary/ended_incarnation_drop_boundary.qnt";
const MAIN: &str = "ended_incarnation_drop_boundary";
const SEED: &str = "0x3871";
const WALKS: (usize, usize) = (300, 4);
const MUTANT_WALKS: (usize, usize) = (160, 3);
const HOLDERS: [Holder; 5] =
  [Holder::Timers, Holder::LateTimers, Holder::Stash, Holder::ChildFailures, Holder::FailedMessage];

/// How many values `holder` keeps.
fn values_in(holder: Holder) -> usize {
  if holder == Holder::FailedMessage {
    1
  } else {
    2
  }
}

/// How many `Error`s tell of the drop of what `holder` keeps. The failure of a child is a value that
/// the actor shares, so its drop publishes nothing (#3992).
fn errors_of(holder: Holder) -> usize {
  if holder == Holder::ChildFailures {
    0
  } else {
    values_in(holder)
  }
}

/// Ends an incarnation that keeps values in `holders`, and checks that each of them is gone with
/// the `Error`s that it publishes and that the rest of the system goes on.
fn end_with(ending: Ending, holders: &[Holder]) -> Incarnation {
  let mut incarnation = Incarnation::start(ending, None);
  // A failed start has ended the incarnation already.
  if ending != Ending::FailedStart {
    holders.iter().for_each(|holder| incarnation.hold(*holder));
    incarnation.end();
  }
  for holder in holders {
    assert_eq!(incarnation.dropped(*holder), values_in(*holder), "{holder:?}: every value is gone once");
    assert_eq!(incarnation.errors(*holder), errors_of(*holder), "{holder:?}: the panics that are published");
  }
  assert!(incarnation.others_run(), "the system goes on");
  incarnation
}

fn assert_stopped(incarnation: &Incarnation) {
  assert_eq!(incarnation.last_hooks(), 1, "`post_stop` runs");
  assert!(incarnation.parent_is_told() && incarnation.watcher_is_told(), "`Terminated` arrives");
}

fn assert_restarted(incarnation: &Incarnation) {
  assert_eq!(incarnation.last_hooks(), 1, "`pre_restart` runs");
  assert!(incarnation.runs_again(), "the next instance handles messages");
  assert!(!incarnation.parent_is_told() && !incarnation.watcher_is_told(), "the actor has not ended");
}

#[test]
fn a_stop_drops_running_timers_under_the_catcher() {
  assert_stopped(&end_with(Ending::Stop, &[Holder::Timers]));
}

#[test]
fn a_stop_drops_timers_of_post_stop_under_the_catcher() {
  assert_stopped(&end_with(Ending::Stop, &[Holder::LateTimers]));
}

#[test]
fn a_stop_drops_the_stash_under_the_catcher() {
  assert_stopped(&end_with(Ending::Stop, &[Holder::Stash]));
}

#[test]
fn a_stop_drops_recorded_child_failures_without_an_error() {
  assert_stopped(&end_with(Ending::Stop, &[Holder::ChildFailures]));
}

#[test]
fn a_restart_drops_running_timers_under_the_catcher() {
  assert_restarted(&end_with(Ending::Restart, &[Holder::Timers]));
}

#[test]
fn a_restart_drops_timers_of_pre_restart_under_the_catcher() {
  assert_restarted(&end_with(Ending::Restart, &[Holder::LateTimers]));
}

#[test]
fn a_restart_drops_the_stash_under_the_catcher() {
  assert_restarted(&end_with(Ending::Restart, &[Holder::Stash]));
}

#[test]
fn a_restart_drops_recorded_child_failures_without_an_error() {
  assert_restarted(&end_with(Ending::Restart, &[Holder::ChildFailures]));
}

#[test]
fn the_failed_message_is_dropped_under_the_catcher() {
  assert_stopped(&end_with(Ending::Stop, &[Holder::FailedMessage]));
  assert_restarted(&end_with(Ending::Restart, &[Holder::FailedMessage]));
}

#[test]
fn a_failed_start_drops_its_timers_under_the_catcher() {
  let incarnation = end_with(Ending::FailedStart, &[Holder::Timers]);
  assert!(incarnation.runs_again(), "the second start succeeds");
}

#[test]
fn an_incarnation_drops_everything_it_keeps() {
  assert_stopped(&end_with(Ending::Stop, &HOLDERS));
  assert_restarted(&end_with(Ending::Restart, &HOLDERS));
}

/// The panic of the hook goes on, and those of the values behind it stay inside.
#[test]
fn an_unwinding_hook_takes_every_value_along() {
  for ending in [Ending::UnwoundStop, Ending::UnwoundRestart] {
    let mut incarnation = Incarnation::start(ending, None);
    HOLDERS.into_iter().filter(|holder| *holder != Holder::Timers).for_each(|holder| incarnation.hold(holder));
    incarnation.end();
    assert_eq!(incarnation.raised(), Raised::ByHook, "{ending:?}: the first panic goes on");
    for holder in HOLDERS {
      let expected = if holder == Holder::Timers { 0 } else { values_in(holder) };
      assert_eq!(incarnation.dropped(holder), expected, "{ending:?}, {holder:?}: every value is gone once");
    }
  }
}

/// The blocked child keeps the actor from its last hook, which would start the late timers.
#[test]
fn a_forced_end_drops_every_value_and_raises_nothing() {
  let mut incarnation = Incarnation::start(Ending::ForcedEnd, None);
  HOLDERS.into_iter().for_each(|holder| incarnation.hold(holder));
  incarnation.end();
  assert_eq!((incarnation.raised(), incarnation.last_hooks()), (Raised::NoPanic, 0), "nobody hears of the end");
  for holder in HOLDERS {
    let expected = if holder == Holder::LateTimers { 0 } else { values_in(holder) };
    assert_eq!(incarnation.dropped(holder), expected, "{holder:?}: every value is gone once");
  }
}

#[test]
fn a_replaced_child_failure_is_dropped_without_an_error() {
  let incarnation = Incarnation::start(Ending::Stop, None);
  incarnation.replace_child_failure();
  assert_eq!(incarnation.dropped(Holder::ChildFailures), 1, "the second failure is still recorded");
  incarnation.end();
  assert_eq!(incarnation.dropped(Holder::ChildFailures), 2, "both failures are gone");
  assert_eq!(incarnation.errors(Holder::ChildFailures), 0, "nobody hears of them");
  assert_stopped(&incarnation);
}

#[test]
fn a_task_that_fails_to_cancel_takes_the_place_of_the_last_hook() {
  for ending in [Ending::Stop, Ending::Restart] {
    let mut incarnation = Incarnation::start(ending, Tasks::Stuck.scheduler());
    incarnation.hold(Holder::Timers);
    incarnation.end();
    assert_eq!(incarnation.cancel_errors(), 1, "{ending:?}: the failure is published");
    assert_eq!(incarnation.last_hooks(), 0, "{ending:?}: the hook does not run");
    assert_eq!(incarnation.dropped(Holder::Timers), 2, "{ending:?}: the messages are gone");
  }
}

/// Whether the scheduler of the system can cancel a task, or panics as it does.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(tag = "tag")]
enum Tasks {
  Cancellable,
  Stuck,
}

impl Tasks {
  /// Returns the scheduler that takes the place of the default one.
  fn scheduler(self) -> Option<SchedulerSetup> {
    match self {
      | Self::Cancellable => None,
      | Self::Stuck => Some(SchedulerSetup::new(|_, _, _| Arc::new(StuckScheduler) as Arc<dyn Scheduler>)),
    }
  }
}

/// How many values of each place the end of the incarnation has reached.
#[derive(Clone, Copy, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Values {
  timers: usize,
  late_timers: usize,
  stash: usize,
  child_failures: usize,
  failed_message: usize,
}

impl Values {
  fn count(of: impl Fn(Holder) -> usize) -> Self {
    Self {
      timers: of(Holder::Timers),
      late_timers: of(Holder::LateTimers),
      stash: of(Holder::Stash),
      child_failures: of(Holder::ChildFailures),
      failed_message: of(Holder::FailedMessage),
    }
  }
}

/// What the end of the incarnation has shown so far.
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Observed {
  dropped: Values,
  errors: Values,
  cancel_errors: usize,
  raised: Raised,
  last_hooks: usize,
  parent_told: bool,
  watcher_told: bool,
  runs_again: bool,
  others_run: bool,
}

impl Observed {
  fn before_the_start() -> Self {
    Self {
      dropped: Values::default(),
      errors: Values::default(),
      cancel_errors: 0,
      raised: Raised::NoPanic,
      last_hooks: 0,
      parent_told: false,
      watcher_told: false,
      runs_again: false,
      others_run: true,
    }
  }

  fn of(incarnation: &Incarnation) -> Self {
    Self {
      dropped: Values::count(|holder| incarnation.dropped(holder)),
      errors: Values::count(|holder| incarnation.errors(holder)),
      cancel_errors: incarnation.cancel_errors(),
      raised: incarnation.raised(),
      last_hooks: incarnation.last_hooks(),
      parent_told: incarnation.parent_is_told(),
      watcher_told: incarnation.watcher_is_told(),
      runs_again: incarnation.runs_again(),
      others_run: incarnation.others_run(),
    }
  }
}

impl Fields for Observed {
  fn fields(&self) -> Vec<(&'static str, String)> {
    vec![
      ("droppedTimers", self.dropped.timers.to_string()),
      ("droppedLateTimers", self.dropped.late_timers.to_string()),
      ("droppedStash", self.dropped.stash.to_string()),
      ("droppedChildFailures", self.dropped.child_failures.to_string()),
      ("droppedFailedMessage", self.dropped.failed_message.to_string()),
      ("errorsTimers", self.errors.timers.to_string()),
      ("errorsLateTimers", self.errors.late_timers.to_string()),
      ("errorsStash", self.errors.stash.to_string()),
      ("errorsChildFailures", self.errors.child_failures.to_string()),
      ("errorsFailedMessage", self.errors.failed_message.to_string()),
      ("cancelErrors", self.cancel_errors.to_string()),
      ("raised", format!("{:?}", self.raised)),
      ("lastHooks", self.last_hooks.to_string()),
      ("parentTold", self.parent_told.to_string()),
      ("watcherTold", self.watcher_told.to_string()),
      ("runsAgain", self.runs_again.to_string()),
      ("othersRun", self.others_run.to_string()),
    ]
  }
}

/// Every end that the walks took, with a place that kept values then.
type Ends = BTreeSet<(Ending, Tasks, Holder)>;

struct IncarnationDriver {
  live: Option<(Incarnation, Ending, Tasks)>,
  held: BTreeSet<Holder>,
  trail: Rc<RefCell<Trail>>,
  ends: Rc<RefCell<Ends>>,
}

fn pick<T: DeserializeOwned>(step: &dyn StepView, name: &str) -> QuintResult<T> {
  let value = step.nondet_pick(name).ok_or_else(|| io::Error::other(format!("missing nondet pick `{name}`")))?;
  Ok(T::deserialize(value.clone())?)
}

impl IncarnationDriver {
  fn start(&mut self, ending: Ending, tasks: Tasks) {
    self.live = Some((Incarnation::start(ending, tasks.scheduler()), ending, tasks));
    if ending == Ending::FailedStart {
      self.ends.borrow_mut().insert((ending, tasks, Holder::Timers));
    }
  }

  fn hold(&mut self, holders: BTreeSet<Holder>) {
    let (incarnation, ..) = self.live.as_mut().expect("the walk has started the actor");
    holders.iter().for_each(|holder| incarnation.hold(*holder));
    self.held = holders;
  }

  fn end(&mut self) {
    let (incarnation, ending, tasks) = self.live.as_ref().expect("the walk has started the actor");
    incarnation.end();
    self.ends.borrow_mut().extend(self.held.iter().map(|holder| (*ending, *tasks, *holder)));
  }
}

impl ReplayDriver for IncarnationDriver {
  type State = Compared<Observed>;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], ..ReplayConfig::default() }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    let action = step.action_taken();
    if !self.trail.borrow_mut().begin(action) {
      return Ok(());
    }
    match action {
      | "init" => {
        self.live = None;
        self.held.clear();
      },
      | "start" | "startAbnormal" => self.start(pick(step, "ending")?, pick(step, "tasks")?),
      | "mutantFailedStartEscapes" => self.start(Ending::FailedStart, Tasks::Cancellable),
      | "hold" | "holdOne" => self.hold(pick(step, "holders")?),
      | "end"
      | "mutantStopTimersEscape"
      | "mutantRestartStashEscapes"
      | "mutantRestartFailuresEscape"
      | "mutantFailedMessageEscapes"
      | "mutantOneCatcherForAll"
      | "mutantChildFailuresArePublished"
      | "mutantLateTimersStay"
      | "mutantDropReplacesHook"
      | "mutantHookRunsBehindStuckTask"
      | "mutantUnwindKeepsLateTimers"
      | "mutantDropReplacesHookPanic"
      | "mutantForcedEndKeepsStash"
      | "mutantForcedEndRaisesDrop" => self.end(),
      | "rest" => {},
      | other => return Err(io::Error::other(format!("unexpected action `{other}`")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for IncarnationDriver {
  type State = Compared<Observed>;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<IncarnationDriver> for Compared<Observed> {
  fn from_driver(driver: &IncarnationDriver) -> QuintResult<Self> {
    let observed = driver.live.as_ref().map_or_else(Observed::before_the_start, |(live, ..)| Observed::of(live));
    Ok(Self::observed(observed, &driver.trail))
  }
}

fn replay(mode: ReplayMode, step: &str, (samples, steps): (usize, usize)) -> (Differences, Ends) {
  let (trail, ends) = (Rc::default(), Rc::default());
  let driver =
    IncarnationDriver { live: None, held: BTreeSet::new(), trail: Rc::clone(&trail), ends: Rc::clone(&ends) };
  let config = Config {
    test_name: format!("{MAIN}::{step}"),
    gen_config: RunConfig {
      spec: SPEC.to_string(),
      main: Some(MAIN.to_string()),
      init: None,
      step: Some(step.to_string()),
      max_samples: Some(samples),
      max_steps: Some(steps),
      seed: SEED.to_string(),
    },
  };
  match mode {
    | ReplayMode::Cache => ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver),
    | ReplayMode::Live => run_test(driver, config),
  }
  .unwrap_or_else(|error| panic!("{error:#}"));
  let (_, differences) = trail.borrow().outcome();
  let ends = ends.borrow().clone();
  (differences, ends)
}

fn matches_the_spec(mode: ReplayMode) {
  let (differences, ends) = replay(mode, "step", WALKS);
  assert_eq!(differences, Differences::new(), "the end of an incarnation follows {MAIN}.qnt");
  for tasks in [Tasks::Cancellable, Tasks::Stuck] {
    assert!(ends.contains(&(Ending::FailedStart, tasks, Holder::Timers)), "walks fail a start with {tasks:?}");
    let endings = [Ending::Stop, Ending::Restart, Ending::UnwoundStop, Ending::UnwoundRestart, Ending::ForcedEnd];
    for (ending, holder) in endings.into_iter().flat_map(|end| HOLDERS.map(|at| (end, at))) {
      assert!(ends.contains(&(ending, tasks, holder)), "walks end with {ending:?}, {tasks:?} and {holder:?}");
    }
  }
}

type ExpectedDiff = (&'static str, &'static str, &'static str);

fn rejects_each_mutant(mode: ReplayMode) {
  let mutants: [(&str, &[ExpectedDiff]); 14] = [
    (
      "StopTimersEscape",
      &[
        ("errorsTimers", "0", "2"),
        ("lastHooks", "0", "1"),
        ("parentTold", "false", "true"),
        ("watcherTold", "false", "true"),
        ("othersRun", "false", "true"),
      ],
    ),
    (
      "RestartStashEscapes",
      &[("errorsStash", "0", "2"), ("runsAgain", "false", "true"), ("othersRun", "false", "true")],
    ),
    ("RestartFailuresEscape", &[("runsAgain", "false", "true"), ("othersRun", "false", "true")]),
    (
      "FailedStartEscapes",
      &[("errorsTimers", "0", "2"), ("runsAgain", "false", "true"), ("othersRun", "false", "true")],
    ),
    (
      "FailedMessageEscapes",
      &[("errorsFailedMessage", "0", "1"), ("runsAgain", "false", "true"), ("othersRun", "false", "true")],
    ),
    ("OneCatcherForAll", &[("errorsStash", "1", "2")]),
    ("ChildFailuresArePublished", &[("errorsChildFailures", "2", "0")]),
    ("LateTimersStay", &[("droppedLateTimers", "0", "2"), ("errorsLateTimers", "0", "2")]),
    ("DropReplacesHook", &[("lastHooks", "0", "1")]),
    ("HookRunsBehindStuckTask", &[("lastHooks", "1", "0")]),
    ("UnwindKeepsLateTimers", &[("droppedLateTimers", "0", "2")]),
    ("DropReplacesHookPanic", &[("raised", "ByValue", "ByHook")]),
    ("ForcedEndKeepsStash", &[("droppedStash", "0", "2")]),
    ("ForcedEndRaisesDrop", &[("raised", "ByValue", "NoPanic")]),
  ];
  for (mutant, expected) in mutants {
    let (differences, _) = replay(mode, &format!("mutantStep{mutant}"), MUTANT_WALKS);
    assert_eq!(differences, differences_after(&format!("mutant{mutant}"), expected), "walks with mutant{mutant}");
  }
}

fn mode() -> ReplayMode {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE")
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn ended_incarnation_drop_matches_quint_spec() {
  matches_the_spec(mode());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn ended_incarnation_drop_rejects_each_mutant() {
  rejects_each_mutant(mode());
}

#[test]
fn ended_incarnation_drop_matches_the_cached_walks() {
  matches_the_spec(ReplayMode::Cache);
}

#[test]
fn ended_incarnation_drop_rejects_the_cached_mutants() {
  rejects_each_mutant(ReplayMode::Cache);
}
