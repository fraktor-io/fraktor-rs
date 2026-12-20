// SPDX-License-Identifier: Apache-2.0

/// Bounds how many predicate evaluations and accepted shrink steps a shrinker performs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ShrinkBudget {
  max_evaluations: usize,
  max_steps: usize,
}

impl ShrinkBudget {
  /// Default maximum number of predicate evaluations during shrinking.
  pub const DEFAULT_MAX_EVALUATIONS: usize = 4_096;

  /// Default maximum number of accepted shrinking improvements.
  pub const DEFAULT_MAX_STEPS: usize = 512;

  /// Creates a budget with explicit evaluation and improvement-step limits.
  #[must_use]
  pub const fn new(max_evaluations: usize, max_steps: usize) -> Self {
    Self { max_evaluations, max_steps }
  }

  /// Returns the maximum number of predicate evaluations allowed.
  #[must_use]
  pub const fn max_evaluations(&self) -> usize {
    self.max_evaluations
  }

  /// Returns the maximum number of accepted shrink steps allowed.
  #[must_use]
  pub const fn max_steps(&self) -> usize {
    self.max_steps
  }
}

impl Default for ShrinkBudget {
  fn default() -> Self {
    Self::new(Self::DEFAULT_MAX_EVALUATIONS, Self::DEFAULT_MAX_STEPS)
  }
}
