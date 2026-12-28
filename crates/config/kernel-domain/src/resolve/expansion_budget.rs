// SPDX-License-Identifier: Apache-2.0

//! Sticky byte and step budget bounding HOCON substitution expansion (#1012).

use crate::resolve::ExpansionError;

/// Bounds total resolved bytes and resolution steps to prevent exponential substitution blowup.
///
/// Once any [`Self::consume`] call exceeds `max_bytes` or `max_steps`, the budget enters a sticky
/// exhausted state and every subsequent [`Self::consume`] returns `Err(ExpansionError::Exhausted)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExpansionBudget {
  bytes: u64,
  max_bytes: u64,
  steps: u64,
  max_steps: u64,
  exhausted: bool,
}

impl ExpansionBudget {
  /// Creates a fresh budget with zero bytes and zero steps consumed.
  pub fn new(max_bytes: u64, max_steps: u64) -> Self {
    Self { bytes: 0, max_bytes, steps: 0, max_steps, exhausted: false }
  }

  /// Returns the number of resolved bytes accounted so far.
  pub fn bytes(self) -> u64 {
    self.bytes
  }

  /// Returns the configured maximum number of resolved bytes.
  pub fn max_bytes(self) -> u64 {
    self.max_bytes
  }

  /// Returns the number of resolution steps accounted so far.
  pub fn steps(self) -> u64 {
    self.steps
  }

  /// Returns the configured maximum number of resolution steps.
  pub fn max_steps(self) -> u64 {
    self.max_steps
  }

  /// Returns `true` once the budget has rejected an expansion and become sticky-exhausted.
  pub fn is_exhausted(self) -> bool {
    self.exhausted
  }

  /// Accounts for `added_bytes` and `added_steps`, failing closed and marking the budget exhausted
  /// if either bound would be exceeded.
  ///
  /// # Errors
  ///
  /// Returns [`ExpansionError::BytesExceeded`] or [`ExpansionError::StepsExceeded`] when that bound
  /// would be exceeded, and [`ExpansionError::Exhausted`] on every later call.
  pub fn consume(&mut self, added_bytes: u64, added_steps: u64) -> Result<(), ExpansionError> {
    if self.exhausted {
      return Err(ExpansionError::Exhausted);
    }
    if self.bytes > self.max_bytes || added_bytes > self.max_bytes - self.bytes {
      self.exhausted = true;
      return Err(ExpansionError::BytesExceeded);
    }
    if self.steps > self.max_steps || added_steps > self.max_steps - self.steps {
      self.exhausted = true;
      return Err(ExpansionError::StepsExceeded);
    }
    self.bytes += added_bytes;
    self.steps += added_steps;
    Ok(())
  }
}
