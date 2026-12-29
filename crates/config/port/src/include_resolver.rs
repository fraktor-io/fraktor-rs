// SPDX-License-Identifier: Apache-2.0

//! Access to the documents that `include` statements name.

use crate::{IncludeError, IncludeOutcome, IncludeRequest};

/// Reads the documents that `include` statements name.
///
/// Whoever parses decides whether a missing document is a failure, follows the includes of the documents that are
/// found, and keeps the limits on depth and bytes.
pub trait IncludeResolver {
  /// Reads the documents that `request` stands for.
  ///
  /// # Errors
  ///
  /// Returns an [`IncludeError`] when a document exists and cannot be read. This fails the load even when the include
  /// is not required.
  fn resolve(&self, request: &IncludeRequest) -> Result<IncludeOutcome, IncludeError>;
}
