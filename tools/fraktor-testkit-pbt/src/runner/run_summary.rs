// SPDX-License-Identifier: Apache-2.0

/// Summary returned when all fixed-seed cases in a property run pass.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RunSummary {
  cases_run: usize,
  total_steps: usize,
}

impl RunSummary {
  /// Creates a new passing run summary.
  #[must_use]
  pub const fn new(cases_run: usize, total_steps: usize) -> Self {
    Self { cases_run, total_steps }
  }

  /// Returns the number of fixed-seed cases executed.
  #[must_use]
  pub const fn cases_run(&self) -> usize {
    self.cases_run
  }

  /// Returns the total number of generated sequence items executed across all cases.
  #[must_use]
  pub const fn total_steps(&self) -> usize {
    self.total_steps
  }
}
