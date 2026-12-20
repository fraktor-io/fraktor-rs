// SPDX-License-Identifier: Apache-2.0

#[cfg(test)]
#[path = "value_shrinker_test.rs"]
mod tests;

use super::{ShrinkBudget, ShrinkReport, Shrinkable};

/// Shrinks a single [`Shrinkable`] value by greedy candidate search.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ValueShrinker {
  budget: ShrinkBudget,
}

impl ValueShrinker {
  /// Creates a value shrinker governed by `budget`.
  #[must_use]
  pub const fn new(budget: ShrinkBudget) -> Self {
    Self { budget }
  }

  /// Returns the configured shrink budget.
  #[must_use]
  pub const fn budget(&self) -> ShrinkBudget {
    self.budget
  }

  /// Repeatedly replaces `failing` with the first strictly simpler candidate that
  /// still fails `check`, until no candidate fails or the budget is exhausted.
  #[must_use]
  pub fn shrink<T, F>(&self, failing: T, initial_failure: String, mut check: F) -> ShrinkReport<T>
  where
    T: Shrinkable,
    F: FnMut(&T) -> Result<(), String>,
  {
    let original = failing.clone();
    let mut current = failing;
    let mut failure = initial_failure;
    let mut steps = 0;
    let mut evaluations = 0;

    while evaluations < self.budget.max_evaluations() && steps < self.budget.max_steps() {
      let mut improved = false;
      for candidate in current.shrink_candidates() {
        if evaluations >= self.budget.max_evaluations() {
          break;
        }
        evaluations += 1;
        if let Err(reason) = check(&candidate) {
          current = candidate;
          failure = reason;
          steps += 1;
          improved = true;
          break;
        }
      }
      if !improved {
        break;
      }
    }

    ShrinkReport::new(original, current, steps, evaluations, failure)
  }
}
