// SPDX-License-Identifier: Apache-2.0
//! Where a replay leaves a model that breaks one of its rules.

use std::{cell::RefCell, rc::Rc};

use anyhow::Result;

/// What a driver called, in order, with what the crate answered.
pub type Log<A> = Rc<RefCell<Vec<(String, A)>>>;

/// What the crate answered at the last step of a run whose last step breaks one rule of the model.
///
/// The replay has to stop at that step: the action `mutant` after `before` calls that agree.
pub fn answer_at<A: Clone>(replay: Result<()>, log: &Log<A>, before: usize, mutant: &str) -> A {
  let error = replay.expect_err("the crate must not follow the broken model");
  let text = format!("{error:#}");
  assert!(text.to_ascii_lowercase().contains("state invariant failed"), "{mutant}: {text}");
  let calls = log.borrow();
  assert_eq!(calls.len(), before + 1, "the replay must stop at {mutant}");
  let (action, answer) = &calls[before];
  assert_eq!(action, mutant);
  answer.clone()
}
