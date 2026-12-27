// SPDX-License-Identifier: Apache-2.0

//! Which evaluations of a field are kept for the next reference to it (#3128).

/// What the evaluation of a field gave.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FieldOutcome {
  /// A value without substitutions.
  Resolved,
  /// A value that still holds a substitution.
  Unresolved,
  /// No value: the field is left out.
  Omitted,
}

impl FieldOutcome {
  /// Whether the outcome is the one of every later evaluation too, so that it may be remembered.
  /// `omission_is_final` is the answer of [`CycleCut::end_visit`](super::CycleCut::end_visit).
  #[must_use]
  pub const fn is_memoized(self, omission_is_final: bool) -> bool {
    match self {
      | Self::Resolved => true,
      | Self::Unresolved => false,
      | Self::Omitted => omission_is_final,
    }
  }
}
