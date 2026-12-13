// SPDX-License-Identifier: Apache-2.0

//! Result of a tail-chopped lookup.

/// The first value received or a final timeout.
#[derive(Debug, PartialEq, Eq)]
pub enum Outcome {
  /// The value returned by the first target to respond.
  Found(&'static str),
  /// The timer expired while waiting for a reply from either target.
  TimedOut,
}
