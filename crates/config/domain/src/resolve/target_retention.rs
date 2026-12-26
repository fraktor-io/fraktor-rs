// SPDX-License-Identifier: Apache-2.0

//! Retention of the result that a substitution target got while another field was resolved (#1015).

/// Decides whether the result of a substitution target is the value of that target everywhere.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TargetRetention {
  /// Every substitution to the target, and the target itself, have this result.
  Retained,
  /// The result holds only for the substitution at hand.
  Discarded,
}

impl TargetRetention {
  /// Decides per `HOCON.md` lines 784-806, by which a substitution and its target have one value.
  ///
  /// A result that looked backward in one of the `open_windows` that surround the target belongs to
  /// that window. `lowest_read` is the lowest index of the windows that it looked into. An
  /// `is_missing` target that broke a cycle is itself the missing link, which it is only as seen from
  /// inside that cycle. A target that has a value in spite of the broken cycle is complete.
  pub fn decide(is_missing: bool, cycle_broken: bool, lowest_read: Option<usize>, open_windows: usize) -> Self {
    if let Some(index) = lowest_read {
      if index < open_windows {
        return Self::Discarded;
      }
    }
    if is_missing && cycle_broken {
      Self::Discarded
    } else {
      Self::Retained
    }
  }
}
