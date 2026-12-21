// SPDX-License-Identifier: Apache-2.0
//! Result of evaluating automated review-bot waiting windows for a PR head.

/// Review gate decision for CodeRabbit and Cursor Bugbot on a PR head.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReviewGateVerdict {
  /// No review bot needs to be waited on; arming may proceed.
  Ready,
  /// Wait for one or both review bots before arming.
  Wait {
    /// Waiting on CodeRabbit.
    coderabbit: bool,
    /// Waiting on Cursor Bugbot.
    bugbot: bool,
  },
  /// The 60-minute cap elapsed while waiting; arming may proceed with an override note.
  Override {
    /// CodeRabbit was still pending or failed when the cap elapsed.
    coderabbit: bool,
    /// Cursor Bugbot was still running when the cap elapsed.
    bugbot: bool,
  },
}

impl ReviewGateVerdict {
  /// Whether this verdict blocks arming the PR head.
  pub const fn is_waiting(self) -> bool {
    matches!(self, Self::Wait { .. })
  }

  /// Whether this verdict overrides an outstanding review wait due to the cap.
  pub const fn is_override(self) -> bool {
    matches!(self, Self::Override { .. })
  }
}
