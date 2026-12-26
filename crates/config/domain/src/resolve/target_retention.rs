// SPDX-License-Identifier: Apache-2.0

//! Retention of the result that a substitution target got while another field was resolved (#1015).

use crate::resolve::WindowReads;

/// Decides whether the result of a substitution target is the value of that target everywhere.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TargetRetention {
  /// Every substitution to the target, and the target itself, have this result.
  Retained,
  /// The result holds only for the substitution at hand.
  Discarded,
}

impl TargetRetention {
  /// Decides per `HOCON.md` lines 784-806 and 843-853, by which a substitution and its target have one
  /// value.
  ///
  /// `reads` are the looks into windows, of which `open_windows` surround the target. A result with a
  /// value from one of those belongs to that window, unless the value settled the reference, which
  /// `WindowReads::with_value_read` leaves out. A target that `is_missing` because it broke a
  /// cycle, or because such a window had nothing to give, is itself the missing link, which it is only
  /// as seen from inside that cycle. A target that has a value in spite of a missing link is complete.
  pub fn decide(is_missing: bool, cycle_broken: bool, reads: WindowReads, open_windows: usize) -> Self {
    if reads.found_value_in(open_windows) {
      return Self::Discarded;
    }
    if is_missing && (cycle_broken || reads.found_nothing_in(open_windows)) {
      Self::Discarded
    } else {
      Self::Retained
    }
  }
}
