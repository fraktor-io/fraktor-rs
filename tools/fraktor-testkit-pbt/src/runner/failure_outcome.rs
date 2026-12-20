// SPDX-License-Identifier: Apache-2.0

use std::{
  error::Error,
  fmt::{Debug, Display, Formatter, Result as FmtResult},
  path::{Path, PathBuf},
};

use crate::corpus::{FailureRecord, PersistenceError};

/// Detailed diagnostic returned when a fixed-seed property run finds a failing sequence.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FailureOutcome<T> {
  record: FailureRecord<T>,
  shrink_steps: usize,
  shrink_evaluations: usize,
  persisted_to: Option<PathBuf>,
  persistence_error: Option<PersistenceError>,
}

impl<T> FailureOutcome<T> {
  /// Creates a new failure outcome.
  #[must_use]
  pub fn new(
    record: FailureRecord<T>,
    shrink_steps: usize,
    shrink_evaluations: usize,
    persisted_to: Option<PathBuf>,
    persistence_error: Option<PersistenceError>,
  ) -> Self {
    Self { record, shrink_steps, shrink_evaluations, persisted_to, persistence_error }
  }

  /// Returns the shrunk failure record.
  #[must_use]
  pub fn record(&self) -> &FailureRecord<T> {
    &self.record
  }

  /// Returns how many shrink improvements were accepted.
  #[must_use]
  pub const fn shrink_steps(&self) -> usize {
    self.shrink_steps
  }

  /// Returns how many predicate evaluations shrinking performed.
  #[must_use]
  pub const fn shrink_evaluations(&self) -> usize {
    self.shrink_evaluations
  }

  /// Returns the file path where the failure record was persisted, if any.
  #[must_use]
  pub fn persisted_to(&self) -> Option<&Path> {
    self.persisted_to.as_deref()
  }

  /// Returns any persistence error encountered while trying to save the failure record.
  #[must_use]
  pub fn persistence_error(&self) -> Option<&PersistenceError> {
    self.persistence_error.as_ref()
  }
}

impl<T: Debug> Display for FailureOutcome<T> {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    write!(
      f,
      "property `{}` failed on seed {:#018x} (shrunk {} -> {} step(s) in {} step(s) / {} eval(s)): {}\nminimal sequence: {:?}",
      self.record.property(),
      self.record.seed(),
      self.record.original_len(),
      self.record.sequence().len(),
      self.shrink_steps,
      self.shrink_evaluations,
      self.record.failure(),
      self.record.sequence(),
    )?;
    if let Some(path) = &self.persisted_to {
      write!(f, "\npersisted failing sequence to: {}", path.display())?;
    }
    if let Some(err) = &self.persistence_error {
      write!(f, "\nfailed to persist failing sequence: {err}")?;
    }
    Ok(())
  }
}

impl<T: Debug> Error for FailureOutcome<T> {}
