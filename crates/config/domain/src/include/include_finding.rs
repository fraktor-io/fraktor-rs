// SPDX-License-Identifier: Apache-2.0

//! What an `include` statement stands for once its target was looked for (`HOCON.md:1051-1072`).

/// The answer to an `include` statement.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IncludeFinding {
  /// The documents that were found.
  Documents,
  /// An empty object, since nothing was found and nobody requires it.
  EmptyObject,
  /// The load fails, since a required target does not exist.
  Failure,
}

impl IncludeFinding {
  /// Decides the answer from the number of documents that were found. `is_required` tells whether `required()` stands
  /// around the target.
  #[must_use]
  pub const fn decide(documents: usize, is_required: bool) -> Self {
    if documents > 0 {
      Self::Documents
    } else if is_required {
      Self::Failure
    } else {
      Self::EmptyObject
    }
  }
}
