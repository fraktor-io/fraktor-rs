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

use std::{cell::RefCell, collections::BTreeSet, path::Path, rc::Rc};

use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver as ItfReplayDriver, ReplayMode, StepView};
use quint_connect::{Driver, Result as ReplayResult, State, Step};
use serde::{de::DeserializeOwned, Deserialize};
use serde_json::Value;

/// Code under test that a walk of a spec drives.
pub(crate) trait Replayed {
  /// Takes one action of the spec, with the values the walk picked for it.
  fn apply(&mut self, action: &str, picks: &Picks<'_>);

  /// The variables of the spec that the code shows, by name. Others are not compared.
  fn observe(&self) -> Value;
}

/// The values a step picked.
pub(crate) struct Picks<'a>(&'a dyn StepView);

impl Picks<'_> {
  pub(crate) fn get<T: DeserializeOwned>(&self, name: &str) -> T {
    let value = self.0.nondet_pick(name).unwrap_or_else(|| panic!("the step picks no `{name}`"));
    T::deserialize(value.clone()).unwrap_or_else(|error| panic!("`{name}`: {error}"))
  }
}

/// What a test reads after the runner has consumed the driver.
#[derive(Clone, Debug, Default)]
pub(crate) struct Log {
  walk: String,
  pub(crate) actions: Rc<RefCell<BTreeSet<String>>>,
  pub(crate) action: Rc<RefCell<String>>,
  /// Action, expected state and observed state at the first divergence.
  pub(crate) first_mismatch: Rc<RefCell<Option<(String, Value, Value)>>>,
  /// Paths of the compared values that differ after the last action.
  pub(crate) differing: Rc<RefCell<BTreeSet<String>>>,
  /// The first mismatching pair, in model and implementation order.
  pub(crate) mismatch: Rc<RefCell<Option<(Value, Value)>>>,
}

pub(crate) struct ReplayDriver<T> {
  target: T,
  log: Log,
}

#[derive(Debug, Deserialize)]
#[serde(from = "Value")]
pub(crate) struct ComparedState {
  state: Value,
  log: Option<Log>,
}

impl From<Value> for ComparedState {
  fn from(state: Value) -> Self {
    Self { state: with_integers(state), log: None }
  }
}

/// `quint-connect` hands the integers of a trace to serde as decimal strings. No spec replayed here has
/// a string that reads as a number.
fn with_integers(value: Value) -> Value {
  match value {
    | Value::String(text) => text.parse::<i64>().map_or(Value::String(text), Value::from),
    | Value::Array(items) => items.into_iter().map(with_integers).collect(),
    | Value::Object(fields) => fields.into_iter().map(|(name, field)| (name, with_integers(field))).collect(),
    | other => other,
  }
}

fn collect_differing(path: &str, observed: &Value, expected: &Value, differing: &mut BTreeSet<String>) {
  match (observed, expected) {
    | (Value::Object(fields), Value::Object(model)) if !fields.contains_key("tag") => {
      for (name, value) in fields {
        let path = if path.is_empty() { name.clone() } else { format!("{path}.{name}") };
        collect_differing(&path, value, model.get(name).unwrap_or(&Value::Null), differing);
      }
    },
    | _ if observed == expected => {},
    | _ => {
      differing.insert(path.to_owned());
    },
  }
}

impl PartialEq for ComparedState {
  fn eq(&self, other: &Self) -> bool {
    let (observed, model) = if self.log.is_some() { (self, other) } else { (other, self) };
    let mut differing = BTreeSet::new();
    collect_differing("", &observed.state, &model.state, &mut differing);
    let agrees = differing.is_empty();
    let log = observed.log.as_ref().expect("one side is the code under test");
    if !agrees {
      log
        .first_mismatch
        .borrow_mut()
        .get_or_insert_with(|| (log.action.borrow().clone(), model.state.clone(), observed.state.clone()));
      log.mismatch.borrow_mut().get_or_insert_with(|| (model.state.clone(), observed.state.clone()));
    }
    *log.differing.borrow_mut() = differing;
    agrees
  }
}

impl<T: Replayed> ItfReplayDriver for ReplayDriver<T> {
  type State = ComparedState;

  fn step(&mut self, step: &dyn StepView) -> ReplayResult {
    let action = step.action_taken();
    self.log.actions.borrow_mut().insert(action.to_owned());
    action.clone_into(&mut self.log.action.borrow_mut());
    self.target.apply(action, &Picks(step));
    Ok(())
  }

  fn observe_state(&self) -> ReplayResult<Self::State> {
    Ok(ComparedState { state: self.target.observe(), log: Some(self.log.clone()) })
  }
}

impl<T: Replayed> State<ReplayDriver<T>> for ComparedState {
  fn from_driver(driver: &ReplayDriver<T>) -> ReplayResult<Self> {
    driver.observe_state()
  }
}

impl<T: Replayed> Driver for ReplayDriver<T> {
  type State = ComparedState;

  fn step(&mut self, step: &Step) -> ReplayResult {
    ItfReplayDriver::step(self, step)
  }
}

/// Returns `true` when `FRAKTOR_MBT_MODE` selects cached ITF replay.
pub(crate) fn is_cache_mode() -> bool {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache
}

/// Replays `driver` against a cached ITF entry via `ItfRunner`.
pub(crate) fn replay_cached<T: Replayed>(driver: ReplayDriver<T>, entry_id: &str) -> ReplayResult<()> {
  ItfRunner::replay_entry(Path::new(env!("CARGO_MANIFEST_DIR")), entry_id, driver)
}

/// The driver that replays the walks called `walk` on `target`, and the log to judge the outcome with.
/// Each test builds its own configuration and calls the runner itself, so that the MBT gate sees which
/// spec it replays.
pub(crate) fn drive<T: Replayed>(walk: &str, target: T) -> (ReplayDriver<T>, Log) {
  let log = Log { walk: walk.to_owned(), ..Log::default() };
  (ReplayDriver { target, log: log.clone() }, log)
}

impl Log {
  /// The code must have followed the walks. Returns the actions they took.
  pub(crate) fn assert_followed(self, outcome: ReplayResult<()>) -> BTreeSet<String> {
    if let Err(error) = outcome {
      panic!("`{}` diverges on {:?}: {error:#}", self.action.borrow(), self.differing.borrow());
    }
    self.actions.take()
  }

  /// The walks break one rule. They must have parted from the code at one of `actions`, and only
  /// on values in or below `governed`.
  pub(crate) fn assert_rejected(&self, outcome: ReplayResult<()>, actions: &[&str], governed: &[&str]) {
    let (walk, differing) = (&self.walk, self.differing.borrow());
    assert!(outcome.is_err(), "`{walk}` agrees with the implementation");
    let action = self.action.borrow();
    assert!(actions.contains(&action.as_str()), "`{walk}` diverges at `{action}` on {differing:?}");
    assert!(!differing.is_empty(), "`{walk}` failed without a differing state");
    let below = |path: &str| {
      governed.iter().any(|name| path.strip_prefix(name).is_some_and(|rest| rest.is_empty() || rest.starts_with('.')))
    };
    assert!(differing.iter().all(|path| below(path)), "`{walk}` diverges on {differing:?}");
  }
}
