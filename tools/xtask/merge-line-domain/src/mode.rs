// SPDX-License-Identifier: Apache-2.0
//! Merge-line execution mode (`Mode::Shadow` read-only vs `Mode::Act` mutating).
use core::fmt;

/// Execution mode for the merge-line controller.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Mode {
  /// Read-only evaluation: computes decisions and summary without authorizing any GitHub write.
  Shadow,
  /// Mutating mode: authorizes GitHub writes when evidence is complete and head is revalidated.
  Act,
}

impl fmt::Debug for Mode {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::Shadow => f.write_str("Shadow"),
      | Self::Act => f.write_str("Act"),
    }
  }
}
