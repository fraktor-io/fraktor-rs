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

//! Replays `specs/retry.qnt` against the polled `retry_with` future.
//!
//! `retry_matches_quint_spec` replays random traces through `quint-connect`
//! (the quint job). The named runs come from `tests/retry_traces.json`, written
//! by `scripts/quint_run_fixtures.py`, and run without the quint CLI: each step
//! of a run is applied to the future and the state after it compared with the
//! model's. The last step of a run, `step`, is the `.fail()` that no action is
//! enabled; the future has completed or been dropped, which the state shows.
//!
//! The negative control replays a run of each of three mutants of the spec
//! (#1159): a rejected attempt waits beyond the budget, the next attempt starts
//! before the deadline, and a drop while waiting keeps the future waiting. Each
//! run ends at the step the mutant changes, and the future must differ from the
//! mutant there, in the phase.

use alloc::rc::Rc;
use alloc::string::String;
use alloc::vec::Vec;
use alloc::{boxed::Box, format};
use core::cell::RefCell;
use core::future::{poll_fn, Future};
use core::num::NonZeroUsize;
use core::pin::Pin;
use core::task::{Context, Poll, Waker};

use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result, State, Step};
use serde::{Deserialize, Deserializer};

use super::super::retry_with;
use crate::kernel::tests::{pick_i64, run_mbt};

/// A step of a run in the fixture: the action of the run's `.then(...)` chain
/// and the model's state after it.
use core::result;
use serde::de::Error;
use std::io;
#[derive(Deserialize)]
struct FixtureStep {
  action: String,
  state: RetryState,
}

/// The runs of the spec, by name. The ITF decoder reads a record only as a
/// struct; a mutant's fixture holds one of them.
#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
struct Runs {
  retry_waits_until_deadline_test: Vec<FixtureStep>,
  last_failure_at_exhaustion_test: Vec<FixtureStep>,
  zero_budget_test: Vec<FixtureStep>,
  cancel_before_first_poll_test: Vec<FixtureStep>,
  cancel_attempt_test: Vec<FixtureStep>,
  cancel_wait_test: Vec<FixtureStep>,
}

impl Runs {
  fn load(text: &str) -> Self {
    itf::from_str(text).expect("decode the retry traces")
  }

  fn all(&self) -> [(&'static str, &[FixtureStep]); 6] {
    [
      ("retryWaitsUntilDeadlineTest", self.retry_waits_until_deadline_test.as_slice()),
      ("lastFailureAtExhaustionTest", self.last_failure_at_exhaustion_test.as_slice()),
      ("zeroBudgetTest", self.zero_budget_test.as_slice()),
      ("cancelBeforeFirstPollTest", self.cancel_before_first_poll_test.as_slice()),
      ("cancelAttemptTest", self.cancel_attempt_test.as_slice()),
      ("cancelWaitTest", self.cancel_wait_test.as_slice()),
    ]
  }
}

type AttemptResult = result::Result<i64, i64>;
type Retry = Pin<Box<dyn Future<Output = AttemptResult>>>;

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Phase {
  Unpolled,
  Attempting,
  Waiting,
  Completed {
    #[serde(deserialize_with = "phase_result")]
    value: i64,
  },
  Dropped,
}

// ITF buffers integers inside tagged variants as decimal strings.
fn phase_result<'de, D: Deserializer<'de>>(deserializer: D) -> result::Result<i64, D::Error> {
  String::deserialize(deserializer)?.parse().map_err(Error::custom)
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
struct Wait {
  number: usize,
  deadline: i64,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct RetryState {
  phase: Phase,
  additional_attempts: usize,
  now: i64,
  started_at: Vec<i64>,
  waits: Vec<Wait>,
}

#[derive(Default)]
struct Observations {
  now: i64,
  attempt_result: Option<AttemptResult>,
  active: Option<Phase>,
  started_at: Vec<i64>,
  waits: Vec<Wait>,
}

struct ActiveFuture(Rc<RefCell<Observations>>);

impl ActiveFuture {
  fn new(observations: Rc<RefCell<Observations>>, phase: Phase) -> Self {
    assert!(observations.borrow_mut().active.replace(phase).is_none(), "attempt and wait futures overlapped");
    Self(observations)
  }
}

impl Drop for ActiveFuture {
  fn drop(&mut self) {
    self.0.borrow_mut().active = None;
  }
}

fn attempt(observations: Rc<RefCell<Observations>>) -> impl Future<Output = AttemptResult> {
  let now = observations.borrow().now;
  observations.borrow_mut().started_at.push(now);
  let active = ActiveFuture::new(observations, Phase::Attempting);
  poll_fn(move |_| active.0.borrow_mut().attempt_result.take().map_or(Poll::Pending, Poll::Ready))
}

fn wait(observations: Rc<RefCell<Observations>>, number: NonZeroUsize) -> impl Future<Output = ()> {
  let deadline = observations.borrow().now + 2;
  observations.borrow_mut().waits.push(Wait { number: number.get(), deadline });
  let active = ActiveFuture::new(observations, Phase::Waiting);
  poll_fn(move |_| if active.0.borrow().now >= deadline { Poll::Ready(()) } else { Poll::Pending })
}

#[derive(Default)]
struct RetryDriver {
  additional_attempts: usize,
  observations: Rc<RefCell<Observations>>,
  retry: Option<Retry>,
  completed: Option<AttemptResult>,
}

impl RetryDriver {
  fn new(additional_attempts: usize) -> Self {
    let observations = Rc::new(RefCell::new(Observations::default()));
    let attempt_observations = Rc::clone(&observations);
    let wait_observations = Rc::clone(&observations);
    let retry = retry_with(
      move || Ok(attempt(Rc::clone(&attempt_observations))),
      additional_attempts,
      result::Result::is_err,
      move |number| wait(Rc::clone(&wait_observations), number),
    );
    Self { additional_attempts, observations, retry: Some(Box::pin(retry)), completed: None }
  }

  fn poll(&mut self) {
    let retry = self.retry.as_mut().expect("active retry");
    if let Poll::Ready(result) = retry.as_mut().poll(&mut Context::from_waker(Waker::noop())) {
      self.completed = Some(result);
    }
  }

  fn finish_attempt(&mut self, accepted: bool) {
    let mut observations = self.observations.borrow_mut();
    let number = i64::try_from(observations.started_at.len()).expect("bounded attempt history");
    observations.attempt_result = Some(if accepted { Ok(number) } else { Err(number) });
    drop(observations);
    self.poll();
  }
}

impl RetryDriver {
  /// Takes one action of the model other than the initial one.
  fn apply(&mut self, action: &str) -> Result {
    match action {
      | "start" => self.poll(),
      | "accept" => self.finish_attempt(true),
      | "reject" => self.finish_attempt(false),
      | "tick" => {
        self.observations.borrow_mut().now += 1;
        self.poll();
      },
      | "cancel" => drop(self.retry.take()),
      | action => return Err(io::Error::other(format!("unknown retry action: {action}")).into()),
    }
    Ok(())
  }
}

/// The first step of `run` after which the future differs from the model:
/// the action, the model's state and the future's.
fn first_difference(run: &[FixtureStep]) -> Option<(String, RetryState, RetryState)> {
  let mut driver = RetryDriver::default();
  for step in run {
    match step.action.split_once('(') {
      | Some(("initWith", budget)) => {
        driver = RetryDriver::new(budget.trim_end_matches(')').parse().expect("a budget"));
      },
      // The run's `.then(step).fail()`: no action is enabled.
      | None if step.action == "step" => {},
      | _ => driver.apply(&step.action).expect("an action of the model"),
    }
    let rust = RetryState::from_driver(&driver).expect("the state of the future");
    if rust != step.state {
      return Some((step.action.clone(), step.state.clone(), rust));
    }
  }
  None
}

impl State<RetryDriver> for RetryState {
  fn from_driver(driver: &RetryDriver) -> Result<Self> {
    let observations = driver.observations.borrow();
    let phase = match (driver.retry.is_some(), driver.completed, observations.active) {
      | (true, None, None) => Phase::Unpolled,
      | (true, None, Some(active)) => active,
      | (true, Some(result), None) => Phase::Completed { value: result.unwrap_or_else(|error| -error) },
      | (false, None, None) => Phase::Dropped,
      | _ => return Err(io::Error::other("a completed or dropped retry retained an active future").into()),
    };
    Ok(Self {
      phase,
      additional_attempts: driver.additional_attempts,
      now: observations.now,
      started_at: observations.started_at.clone(),
      waits: observations.waits.clone(),
    })
  }
}

impl ReplayDriver for RetryDriver {
  type State = RetryState;

  fn config() -> ReplayConfig {
    ReplayConfig::from(Config { state: &["state"], ..Config::default() })
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    match step.action_taken() {
      // Quint 0.32 can label the first frame `step` while retaining the init pick.
      | "init" | "step" => *self = Self::new(usize::try_from(pick_i64(step, "budget")?)?),
      | action => self.apply(action)?,
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for RetryDriver {
  type State = RetryState;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

#[test]
fn dropping_retry_releases_the_active_future() {
  for phase in [Phase::Attempting, Phase::Waiting] {
    let mut driver = RetryDriver::new(2);
    driver.poll();
    if phase == Phase::Waiting {
      driver.finish_attempt(false);
    }
    assert_eq!(RetryState::from_driver(&driver).unwrap().phase, phase);
    let observations = Rc::downgrade(&driver.observations);

    drop(driver.retry.take());

    let state = RetryState::from_driver(&driver).unwrap();
    assert_eq!(state.phase, Phase::Dropped);
    assert_eq!(state.started_at, [0]);
    drop(driver);
    assert!(observations.upgrade().is_none());
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn retry_matches_quint_spec() {
  run_mbt(
    "retry_matches_quint_spec",
    "../../crates/actor/bundle/specs/interface/retry_contract.qnt",
    None,
    "0x303",
    1_000,
    10,
    RetryDriver::default(),
  );
}

#[test]
fn retry_replays_every_run_of_the_spec() {
  let runs = Runs::load(include_str!("../../../../bundle/tests/retry_traces.json"));
  for (run, steps) in runs.all() {
    assert!(!steps.is_empty(), "{run} is in the fixture");
    assert_eq!(first_difference(steps), None, "{run}");
  }
}

#[test]
fn retry_rejects_each_mutant_at_the_step_it_changes() {
  let mutants = [
    (include_str!("../../../../bundle/tests/retry_one_attempt_too_many_traces.json"), "zeroBudgetTest", "reject"),
    (
      include_str!("../../../../bundle/tests/retry_retry_before_the_deadline_traces.json"),
      "retryWaitsUntilDeadlineTest",
      "tick",
    ),
    (include_str!("../../../../bundle/tests/retry_cancel_keeps_waiting_traces.json"), "cancelWaitTest", "cancel"),
  ];
  for (traces, run, at) in mutants {
    let runs = Runs::load(traces);
    let steps =
      runs.all().into_iter().find_map(|(name, steps)| (name == run).then_some(steps)).expect("the mutant's run");
    assert!(!steps.is_empty(), "{run} is in the mutant's fixture");
    let Some((action, model, rust)) = first_difference(steps) else {
      panic!("{run}: the future follows the mutant");
    };
    assert_eq!(action, at, "{run}: the future differs from the mutant at another step");
    // The last step is the one the mutant changes.
    assert_eq!(steps.last().map(|step| step.action.as_str()), Some(at), "{run}");
    assert_ne!(model.phase, rust.phase, "{run}: the future differs from the mutant in the phase");
  }
}
