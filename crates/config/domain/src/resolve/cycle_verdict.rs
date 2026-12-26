// SPDX-License-Identifier: Apache-2.0

//! Decision about a cycle that a substitution runs into (#1015).

/// Outcome of a cycle for one substitution on the way to it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CycleVerdict {
  /// The optional substitution is a link of the cycle and counts as missing.
  Omit,
  /// The cycle is an error for this substitution.
  Fail,
}

impl CycleVerdict {
  /// Decides for a substitution inside the active evaluation `own` about a cycle back to `head`.
  ///
  /// The substitution is a link of the cycle exactly when the cycle starts at `own` or around it.
  pub fn decide(optional: bool, head: usize, own: usize) -> Self {
    if optional && head <= own {
      Self::Omit
    } else {
      Self::Fail
    }
  }
}
