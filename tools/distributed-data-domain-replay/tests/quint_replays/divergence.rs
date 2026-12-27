// SPDX-License-Identifier: Apache-2.0
//! Where a replay leaves a model that breaks one of its rules.

use std::{cell::RefCell, rc::Rc};

use anyhow::Result;

/// What a driver called, in order, with the state of the crate after each call.
pub type Log<V> = Rc<RefCell<Vec<(String, V)>>>;

/// The state of the crate at the last step of a run whose last step breaks one rule of the model.
///
/// The replay has to stop at that step: the action `mutant` after `before` calls that agree.
pub fn state_at<V: Clone>(replay: Result<()>, log: &Log<V>, before: usize, mutant: &str) -> V {
  let error = replay.expect_err("the crate must not follow the broken model");
  let text = format!("{error:#}");
  assert!(text.to_ascii_lowercase().contains("state invariant failed"), "{mutant}: {text}");
  let calls = log.borrow();
  assert_eq!(calls.len(), before + 1, "the replay must stop at {mutant}");
  let (action, state) = &calls[before];
  assert_eq!(action, mutant);
  state.clone()
}
