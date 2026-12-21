// SPDX-License-Identifier: Apache-2.0
//! Outcome of the last hourly heavy run on `main` (#1349, #1558).

/// The state of the last hourly heavy run of main.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LastOutcome {
  /// Queued or in progress: a new run would only queue behind it on the same pool.
  Running,
  Succeeded,
  /// Failed, cancelled or timed out: the same head runs again.
  Failed,
}
