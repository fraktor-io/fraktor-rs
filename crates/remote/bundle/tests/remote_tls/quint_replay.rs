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

use std::{
  cell::{Cell, RefCell},
  collections::BTreeSet,
  fmt::{Debug, Formatter, Result as FmtResult},
  path::Path,
  rc::Rc,
  thread,
  time::{Duration, Instant},
};

use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver as ItfReplayDriver, ReplayMode, StepView};
use quint_connect::{Driver, Result as ReplayResult, State, Step};
use serde::{de::DeserializeOwned, Deserialize};
use serde_json::Value;

use super::session::dilated;

/// Code under test that a walk of a spec drives.
pub(crate) trait Replayed {
  /// Takes one action of the spec, with the values the walk picked for it.
  fn apply(&mut self, action: &str, picks: &Picks<'_>);

  /// The variables of the spec that the code shows, by name. Others are not compared.
  fn observe(&self) -> Value;

  /// For code whose effects arrive on other threads: observes it again and again.
  fn watch(&self) -> Option<Watch> {
    None
  }
}

/// Observes the code under test until it shows what the spec expects.
#[derive(Clone)]
pub(crate) struct Watch {
  observe: Rc<dyn Fn() -> Value>,
  patience: Duration,
}

impl Watch {
  pub(crate) fn new(observe: impl Fn() -> Value + 'static, patience: Duration) -> Self {
    Self { observe: Rc::new(observe), patience }
  }
}

impl Debug for Watch {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    f.debug_struct("Watch").field("patience", &self.patience).finish_non_exhaustive()
  }
}

/// The values a step picked.
pub(crate) struct Picks<'a>(&'a dyn StepView);

impl Picks<'_> {
  pub(crate) fn get<T: DeserializeOwned>(&self, name: &str) -> T {
    let value = self.0.nondet_pick(name).unwrap_or_else(|| panic!("the step picks no `{name}`"));
    T::deserialize(value.clone()).unwrap_or_else(|error| panic!("`{name}`: {error}"))
  }
}

/// Where a walk first parts from the code: its number, the action, and the paths of the values that differ.
type Divergence = (usize, String, BTreeSet<String>);

/// What a test reads after the runner has consumed the driver.
#[derive(Clone, Debug, Default)]
pub(crate) struct Log {
  walk: String,
  /// The walks break a rule, so the replay notes where each of them parts and goes on with the next one.
  breaks_a_rule: bool,
  /// The action that breaks the rule and what it governs, for code that is watched.
  mutant: Option<(String, Vec<String>)>,
  watch: Option<Watch>,
  /// How many walks have begun.
  walks: Rc<Cell<usize>>,
  /// The current walk has parted from the code. What comes after that says nothing.
  has_parted: Rc<Cell<bool>>,
  divergences: Rc<RefCell<Vec<Divergence>>>,
  pub(crate) actions: Rc<RefCell<BTreeSet<String>>>,
  pub(crate) action: Rc<RefCell<String>>,
  /// Paths of the compared values that differ after the last action.
  pub(crate) differing: Rc<RefCell<BTreeSet<String>>>,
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
    let log = observed.log.as_ref().expect("one side is the code under test");
    if log.has_parted.get() {
      return true;
    }
    let differing = log.compare(&observed.state, &model.state);
    let agrees = differing.is_empty();
    if log.breaks_a_rule && !agrees {
      log.has_parted.set(true);
      log.divergences.borrow_mut().push((log.walks.get(), log.action.borrow().clone(), differing));
      return true;
    }
    *log.differing.borrow_mut() = differing;
    agrees
  }
}

impl<T: Replayed> ItfReplayDriver for ReplayDriver<T> {
  type State = ComparedState;

  fn step(&mut self, step: &dyn StepView) -> ReplayResult {
    let action = step.action_taken();
    if matches!(action, "init" | "start") {
      self.log.walks.set(self.log.walks.get() + 1);
      self.log.has_parted.set(false);
    }
    if self.log.has_parted.get() {
      return Ok(());
    }
    self.log.actions.borrow_mut().insert(action.to_owned());
    action.clone_into(&mut self.log.action.borrow_mut());
    self.target.apply(action, &Picks(step));
    Ok(())
  }

  fn observe_state(&self) -> ReplayResult<Self::State> {
    let log = Log { watch: self.target.watch(), ..self.log.clone() };
    Ok(ComparedState { state: self.target.observe(), log: Some(log) })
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

/// Like [`drive`], for walks that break a rule: every walk is played, up to where it parts from the code.
pub(crate) fn drive_broken<T: Replayed>(walk: &str, target: T) -> (ReplayDriver<T>, Log) {
  let log = Log { walk: walk.to_owned(), breaks_a_rule: true, ..Log::default() };
  (ReplayDriver { target, log: log.clone() }, log)
}

/// Like [`drive_broken`], for code that is watched. Its state settles after `action`, on all but `governed`.
pub(crate) fn drive_broken_watched<T: Replayed>(
  walk: &str,
  target: T,
  action: &str,
  governed: &[&str],
) -> (ReplayDriver<T>, Log) {
  let mutant = Some((action.to_owned(), governed.iter().map(ToString::to_string).collect()));
  let log = Log { walk: walk.to_owned(), breaks_a_rule: true, mutant, ..Log::default() };
  (ReplayDriver { target, log: log.clone() }, log)
}

fn is_below(path: &str, governed: &[impl AsRef<str>]) -> bool {
  let rest = |name: &str| path.strip_prefix(name).is_some_and(|rest| rest.is_empty() || rest.starts_with('.'));
  governed.iter().any(|name| rest(name.as_ref()))
}

impl Log {
  /// The paths on which the code differs from the spec. Code that is watched gets time to agree. After an action
  /// that breaks a rule it gets time to do what it does, because the spec expects something else.
  fn compare(&self, observed: &Value, expected: &Value) -> BTreeSet<String> {
    let differing = |observed: &Value| {
      let mut differing = BTreeSet::new();
      collect_differing("", observed, expected, &mut differing);
      differing
    };
    let Some(watch) = &self.watch else { return differing(observed) };
    let governed = self.mutant.as_ref().filter(|(action, _)| *action == *self.action.borrow()).map(|(_, paths)| paths);
    let started = Instant::now();
    loop {
      let differing = differing(&with_integers((watch.observe)()));
      let is_settled = match governed {
        | None => differing.is_empty(),
        | Some(governed) => {
          started.elapsed() > watch.patience / 50 && differing.iter().all(|path| is_below(path, governed))
        },
      };
      if is_settled || started.elapsed() > watch.patience {
        return differing;
      }
      thread::sleep(dilated(Duration::from_millis(1)));
    }
  }

  /// The code must have followed the walks. Returns the actions they took.
  pub(crate) fn assert_followed(self, outcome: ReplayResult<()>) -> BTreeSet<String> {
    if let Err(error) = outcome {
      panic!("`{}` diverges on {:?}: {error:#}", self.action.borrow(), self.differing.borrow());
    }
    self.actions.take()
  }

  /// The walks break one rule. All `walks` of them must have been played, some must have parted from the code,
  /// and each of those at one of `actions`, and only on values in or below `governed`.
  pub(crate) fn assert_rejected(&self, outcome: ReplayResult<()>, walks: usize, actions: &[&str], governed: &[&str]) {
    let walk = &self.walk;
    if let Err(error) = outcome {
      panic!("`{walk}` stops at `{}` of walk {}: {error:#}", self.action.borrow(), self.walks.get());
    }
    assert_eq!(self.walks.get(), walks, "`{walk}` was not played to its end");
    let divergences = self.divergences.borrow();
    assert!(!divergences.is_empty(), "`{walk}` agrees with the implementation");
    for (number, action, differing) in divergences.iter() {
      assert!(actions.contains(&action.as_str()), "walk {number} of `{walk}` parts at `{action}` on {differing:?}");
      assert!(
        differing.iter().all(|path| is_below(path, governed)),
        "walk {number} of `{walk}` parts at `{action}` on {differing:?}"
      );
    }
  }
}
