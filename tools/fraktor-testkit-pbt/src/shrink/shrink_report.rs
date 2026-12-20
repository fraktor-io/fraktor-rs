// SPDX-License-Identifier: Apache-2.0

/// Result of shrinking a failing input down to a minimal counterexample.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ShrinkReport<T> {
  original: T,
  minimal: T,
  steps: usize,
  evaluations: usize,
  failure: String,
}

impl<T> ShrinkReport<T> {
  /// Creates a new shrink report.
  #[must_use]
  pub fn new(original: T, minimal: T, steps: usize, evaluations: usize, failure: String) -> Self {
    Self { original, minimal, steps, evaluations, failure }
  }

  /// Returns the original unshrunk failing input.
  #[must_use]
  pub fn original(&self) -> &T {
    &self.original
  }

  /// Returns the minimal failing input found by shrinking.
  #[must_use]
  pub fn minimal(&self) -> &T {
    &self.minimal
  }

  /// Consumes the report and returns the minimal failing input.
  #[must_use]
  pub fn into_minimal(self) -> T {
    self.minimal
  }

  /// Returns how many shrink improvements were accepted.
  #[must_use]
  pub fn steps(&self) -> usize {
    self.steps
  }

  /// Returns the total number of candidate predicate evaluations performed.
  #[must_use]
  pub fn evaluations(&self) -> usize {
    self.evaluations
  }

  /// Returns the failure message reported for the minimal input.
  #[must_use]
  pub fn failure(&self) -> &str {
    &self.failure
  }
}
