// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Records what a `quint-connect` driver replays and where it first diverges from the spec.

use std::{cell::RefCell, collections::BTreeSet, rc::Rc, result};

use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result, State, Step};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::Value;

pub(crate) const SEED: &str = "0x1884";

/// Named place where a mutant of the spec stops agreeing with the implementation.
#[derive(Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct Divergence {
  pub(crate) action: String,
  pub(crate) fields: Vec<String>,
}

impl Divergence {
  pub(crate) fn new(action: &str, fields: &[&str]) -> Self {
    Self { action: action.to_owned(), fields: fields.iter().map(|field| (*field).to_owned()).collect() }
  }
}

#[derive(Debug, Default)]
struct Log {
  actions: BTreeSet<String>,
  current: String,
  /// First divergence of each diverging walk.
  walks: BTreeSet<Divergence>,
  /// Whether the current walk has diverged, so that the rest of it says nothing more.
  diverged: bool,
}

/// Log that a test reads after the runner has consumed the driver.
#[derive(Clone, Debug, Default)]
pub(crate) struct SharedLog(Rc<RefCell<Log>>);

/// Runs `D` and records the actions taken and the first state that differs in each walk.
pub(crate) struct LoggedDriver<D> {
  driver: D,
  log: SharedLog,
}

impl<D> LoggedDriver<D> {
  /// Replays every walk, even after one has diverged. `quint-connect` reads the walks in the order
  /// of the file system, so the walk that diverges first differs between machines.
  pub(crate) fn over_every_walk(driver: D, log: &SharedLog) -> Self {
    Self { driver, log: log.clone() }
  }
}

#[derive(Debug)]
pub(crate) struct LoggedState<S> {
  state: S,
  log: Option<SharedLog>,
}

impl<'de, S: Deserialize<'de>> Deserialize<'de> for LoggedState<S> {
  fn deserialize<De: Deserializer<'de>>(deserializer: De) -> result::Result<Self, De::Error> {
    S::deserialize(deserializer).map(|state| Self { state, log: None })
  }
}

impl<S: PartialEq + Serialize> PartialEq for LoggedState<S> {
  /// Records a difference and reports agreement, so that the replay reaches every walk.
  fn eq(&self, other: &Self) -> bool {
    let Some(log) = self.log.as_ref().or(other.log.as_ref()) else {
      return self.state == other.state;
    };
    let mut log = log.0.borrow_mut();
    if !log.diverged && self.state != other.state {
      let divergence = Divergence { action: log.current.clone(), fields: differing_fields(&self.state, &other.state) };
      log.walks.insert(divergence);
      log.diverged = true;
    }
    true
  }
}

impl<D> State<LoggedDriver<D>> for LoggedState<D::State>
where
  D: Driver,
  D::State: State<D> + Serialize,
{
  fn from_driver(driver: &LoggedDriver<D>) -> Result<Self> {
    Ok(Self { state: D::State::from_driver(&driver.driver)?, log: Some(driver.log.clone()) })
  }
}

impl<D> Driver for LoggedDriver<D>
where
  D: Driver,
  D::State: State<D> + Serialize,
{
  type State = LoggedState<D::State>;

  fn config() -> Config {
    D::config()
  }

  fn step(&mut self, step: &Step) -> Result {
    let mut log = self.log.0.borrow_mut();
    log.actions.insert(step.action_taken.clone());
    log.current.clone_from(&step.action_taken);
    // Only the first action of a walk is an `Init`.
    log.diverged &= !step.action_taken.starts_with("Init");
    if log.diverged {
      return Ok(());
    }
    drop(log);
    self.driver.step(step)
  }
}

impl<D> ReplayDriver for LoggedDriver<D>
where
  D: ReplayDriver,
  D::State: Serialize,
{
  type State = LoggedState<D::State>;

  fn config() -> ReplayConfig {
    D::config()
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    let action = step.action_taken();
    let mut log = self.log.0.borrow_mut();
    log.actions.insert(action.to_owned());
    log.current.clear();
    log.current.push_str(action);
    // Only the first action of a walk is an `Init`.
    log.diverged &= !action.starts_with("Init");
    if log.diverged {
      return Ok(());
    }
    drop(log);
    self.driver.step(step)
  }

  fn observe_state(&self) -> Result<Self::State> {
    Ok(LoggedState { state: self.driver.observe_state()?, log: Some(self.log.clone()) })
  }
}

fn differing_fields<S: Serialize>(left: &S, right: &S) -> Vec<String> {
  let fields = |state: &S| match serde_json::to_value(state).expect("an observed state is plain data") {
    | Value::Object(fields) => fields,
    | other => panic!("an observed state is a record, got {other}"),
  };
  let right = fields(right);
  fields(left).into_iter().filter(|(name, value)| right.get(name) != Some(value)).map(|(name, _)| name).collect()
}

/// Returns the actions of the walks that `outcome` belongs to.
///
/// Fails when the implementation has diverged from the spec.
pub(crate) fn agreed_actions(outcome: Result<()>, log: SharedLog) -> BTreeSet<String> {
  let log = log.0.take();
  if let Err(error) = outcome {
    panic!("the replay stopped at `{}`: {error:#}", log.current);
  }
  assert!(log.walks.is_empty(), "the implementation diverges at {:?}", log.walks);
  log.actions
}

/// Checks that some walk of `mutant` diverges, and that each one first diverges as `allowed` lists.
pub(crate) fn assert_every_divergence(mutant: &str, outcome: Result<()>, log: SharedLog, allowed: &[Divergence]) {
  if let Err(error) = outcome {
    panic!("`{mutant}` stopped the replay: {error:#}");
  }
  let found = log.0.take().walks;
  assert!(!found.is_empty(), "`{mutant}` agrees with the implementation");
  let unexpected: Vec<_> = found.iter().filter(|divergence| !allowed.contains(divergence)).collect();
  assert!(unexpected.is_empty(), "`{mutant}` diverges at {unexpected:?}, but only {allowed:?} show its broken rule");
}

/// Log of two walks that diverge in different ways.
fn log_of_two_divergences() -> (SharedLog, [Divergence; 2]) {
  let found = || [Divergence::new("take", &["size"]), Divergence::new("take", &["taken"])];
  let log = Log { walks: found().into(), ..Log::default() };
  (SharedLog(Rc::new(RefCell::new(log))), found())
}

#[test]
fn every_listed_divergence_is_accepted() {
  let (log, allowed) = log_of_two_divergences();
  assert_every_divergence("mutant", Ok(()), log, &allowed);
}

#[test]
#[should_panic(expected = "`mutant` diverges at [Divergence { action: \"take\", fields: [\"taken\"] }]")]
fn one_unlisted_divergence_among_listed_ones_is_reported() {
  let (log, [listed, _]) = log_of_two_divergences();
  assert_every_divergence("mutant", Ok(()), log, &[listed]);
}

#[test]
#[should_panic(expected = "`mutant` agrees with the implementation")]
fn a_mutant_that_never_diverges_is_reported() {
  assert_every_divergence("mutant", Ok(()), SharedLog::default(), &[]);
}

#[test]
#[should_panic(expected = "the implementation diverges at {Divergence")]
fn a_divergence_of_the_correct_spec_is_reported() {
  let (log, _) = log_of_two_divergences();
  agreed_actions(Ok(()), log);
}
