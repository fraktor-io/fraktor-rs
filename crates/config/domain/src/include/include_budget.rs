// SPDX-License-Identifier: Apache-2.0

//! Limits on how deep includes nest and how many bytes they read in total.

use crate::include::IncludeError;

/// Bounds the include depth and the total number of included bytes of one load.
///
/// The document that is loaded itself has depth zero, so a `max_depth` of zero allows no include.
/// Leaving a document gives its depth back, but never its bytes. A rejected call changes nothing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IncludeBudget {
  depth: u32,
  max_depth: u32,
  bytes: u64,
  max_bytes: u64,
}

impl IncludeBudget {
  /// Creates a budget with no open include and no included bytes.
  pub fn new(max_depth: u32, max_bytes: u64) -> Self {
    Self { depth: 0, max_depth, bytes: 0, max_bytes }
  }

  /// Returns the number of included documents that are open.
  pub fn depth(self) -> u32 {
    self.depth
  }

  /// Returns the largest permitted include depth.
  pub fn max_depth(self) -> u32 {
    self.max_depth
  }

  /// Returns the number of bytes included so far.
  pub fn bytes(self) -> u64 {
    self.bytes
  }

  /// Returns the largest permitted number of included bytes.
  pub fn max_bytes(self) -> u64 {
    self.max_bytes
  }

  /// Opens an included document.
  ///
  /// # Errors
  ///
  /// Returns [`IncludeError::DepthExceeded`] when the depth is already at its maximum.
  pub fn enter(&mut self) -> Result<(), IncludeError> {
    if self.depth >= self.max_depth {
      return Err(IncludeError::DepthExceeded);
    }
    self.depth += 1;
    Ok(())
  }

  /// Closes the included document that was opened last.
  ///
  /// # Errors
  ///
  /// Returns [`IncludeError::DepthUnderflow`] when no included document is open.
  pub fn leave(&mut self) -> Result<(), IncludeError> {
    if self.depth == 0 {
      return Err(IncludeError::DepthUnderflow);
    }
    self.depth -= 1;
    Ok(())
  }

  /// Accounts for `added_bytes` of an included document.
  ///
  /// # Errors
  ///
  /// Returns [`IncludeError::BytesExceeded`] when the total would exceed its maximum.
  pub fn consume(&mut self, added_bytes: u64) -> Result<(), IncludeError> {
    if self.bytes > self.max_bytes || added_bytes > self.max_bytes - self.bytes {
      return Err(IncludeError::BytesExceeded);
    }
    self.bytes += added_bytes;
    Ok(())
  }
}
