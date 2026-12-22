// SPDX-License-Identifier: Apache-2.0

//! Records what a `quint-connect` driver replays and where it first diverges from the spec.

use std::{cell::RefCell, collections::BTreeSet, rc::Rc, result};

use quint_connect::{Driver, Result, State, Step};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::Value;

pub(crate) const SEED: &str = "0x2065";
pub(crate) const SAMPLES: usize = 400;
pub(crate) const STEPS: usize = 30;

/// Named place where a mutant of the spec stops agreeing with the implementation.
#[derive(Debug, PartialEq, Eq)]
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
  divergence: Option<Divergence>,
}

/// Log that a test reads after the runner has consumed the driver.
#[derive(Clone, Debug, Default)]
pub(crate) struct SharedLog(Rc<RefCell<Log>>);

/// Runs `D` and records the actions taken and the first state that differs.
pub(crate) struct LoggedDriver<D> {
  driver: D,
  log: SharedLog,
}

impl<D> LoggedDriver<D> {
  pub(crate) fn new(driver: D, log: &SharedLog) -> Self {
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
  fn eq(&self, other: &Self) -> bool {
    let agrees = self.state == other.state;
    if let (false, Some(log)) = (agrees, self.log.as_ref().or(other.log.as_ref())) {
      let mut log = log.0.borrow_mut();
      log.divergence =
        Some(Divergence { action: log.current.clone(), fields: differing_fields(&self.state, &other.state) });
    }
    agrees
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

  fn step(&mut self, step: &Step) -> Result {
    let mut log = self.log.0.borrow_mut();
    log.actions.insert(step.action_taken.clone());
    log.current.clone_from(&step.action_taken);
    drop(log);
    self.driver.step(step)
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
    panic!("the implementation diverges at {:?}: {error:#}", log.divergence);
  }
  log.actions
}

/// Returns the first divergence of the walks that `outcome` belongs to, which `mutant` has started.
pub(crate) fn first_divergence(mutant: &str, outcome: Result<()>, log: SharedLog) -> Divergence {
  match (outcome, log.0.take().divergence) {
    | (Err(_), Some(divergence)) => divergence,
    | (Err(error), None) => panic!("`{mutant}` failed without a differing state: {error:#}"),
    | (Ok(()), _) => panic!("`{mutant}` agrees with the implementation"),
  }
}
