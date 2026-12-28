// SPDX-License-Identifier: Apache-2.0

//! Notes where each replayed walk first differs from its model.

use std::{
  cell::RefCell,
  collections::{BTreeMap, BTreeSet},
  rc::Rc,
};

use serde::{Deserialize, Deserializer};

/// The compared fields of a state, each with its value.
pub trait Fields {
  fn fields(&self) -> Vec<(&'static str, String)>;
}

/// The first difference of each walk: the action before it, and each field with its value in the model
/// and in the implementation.
pub type Differences = BTreeMap<String, BTreeSet<(&'static str, String, String)>>;

/// The differences of a model whose walks all leave the implementation after `action`.
pub fn differences_after(action: &str, fields: &[(&'static str, &str, &str)]) -> Differences {
  let fields = fields.iter().map(|(field, model, real)| (*field, (*model).to_owned(), (*real).to_owned()));
  Differences::from([(action.to_owned(), fields.collect())])
}

#[derive(Debug, Default)]
struct Log {
  current: String,
  /// Whether the current walk differs already, so that the rest of it says nothing.
  diverged: bool,
  actions: BTreeSet<String>,
  differences: Differences,
}

/// Log that a test reads after the runner has consumed the driver.
#[derive(Clone, Debug, Default)]
pub struct SharedLog(Rc<RefCell<Log>>);

impl SharedLog {
  /// Notes the next action, and tells whether the driver has to take it.
  pub fn begin(&self, action: &str) -> bool {
    let mut log = self.0.borrow_mut();
    log.diverged &= action != "init";
    log.actions.insert(action.to_owned());
    action.clone_into(&mut log.current);
    !log.diverged
  }

  /// Returns the actions of all walks, and where the walks differ.
  pub fn into_outcome(self) -> (BTreeSet<String>, Differences) {
    let log = self.0.take();
    (log.actions, log.differences)
  }

  fn compare(&self, model: &impl Fields, real: &impl Fields) {
    let mut log = self.0.borrow_mut();
    if log.diverged {
      return;
    }
    let pairs = model.fields().into_iter().zip(real.fields());
    let differing: BTreeSet<_> =
      pairs.filter(|(model, real)| model != real).map(|((field, model), (_, real))| (field, model, real)).collect();
    if !differing.is_empty() {
      log.diverged = true;
      let action = log.current.clone();
      log.differences.entry(action).or_default().extend(differing);
    }
  }
}

/// A state that notes its differences and reports agreement, so that the replay reaches every walk.
#[derive(Debug)]
pub struct Compared<S> {
  state: S,
  log: Option<SharedLog>,
}

impl<S> Compared<S> {
  /// The state of the implementation, whose driver writes to `log`.
  pub fn observed(state: S, log: &SharedLog) -> Self {
    Self { state, log: Some(log.clone()) }
  }
}

impl<'de, S: Deserialize<'de>> Deserialize<'de> for Compared<S> {
  fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
    S::deserialize(deserializer).map(|state| Self { state, log: None })
  }
}

impl<S: Fields> PartialEq for Compared<S> {
  fn eq(&self, other: &Self) -> bool {
    match (&self.log, &other.log) {
      | (Some(log), None) => log.compare(&other.state, &self.state),
      | (None, Some(log)) => log.compare(&self.state, &other.state),
      | _ => panic!("a state of the model is compared with one of the implementation"),
    }
    true
  }
}
