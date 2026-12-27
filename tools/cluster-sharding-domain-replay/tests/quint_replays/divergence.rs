// SPDX-License-Identifier: Apache-2.0
//! Where a replay leaves a model that breaks one of its rules, and the arguments of a step.

use std::{cell::RefCell, rc::Rc};

use anyhow::{anyhow, Result};
use fraktor_testkit_itf::replay::StepView;
use serde::de::DeserializeOwned;

/// What a driver called, in order, with what the crate had afterwards.
pub type Log<V> = Rc<RefCell<Vec<(String, V)>>>;

/// What the crate had after the last step of a run whose last step breaks one rule of the model.
///
/// The replay has to stop at that step: the action `mutant` after `before` calls that agree.
pub fn view_at<V: Clone>(replay: Result<()>, log: &Log<V>, before: usize, mutant: &str) -> V {
  let error = replay.expect_err("the crate must not follow the broken model");
  let text = format!("{error:#}");
  assert!(text.to_ascii_lowercase().contains("state invariant failed"), "{mutant}: {text}");
  let calls = log.borrow();
  assert_eq!(calls.len(), before + 1, "the replay must stop at {mutant}");
  let (action, view) = &calls[before];
  assert_eq!(action, mutant);
  view.clone()
}

/// An argument of the step.
pub fn pick<T: DeserializeOwned>(step: &dyn StepView, name: &str) -> Result<T> {
  let value = step.nondet_pick(name).ok_or_else(|| anyhow!("no argument `{name}`"))?;
  Ok(T::deserialize(value.clone())?)
}
