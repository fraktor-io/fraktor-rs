// SPDX-License-Identifier: Apache-2.0

//! When a gateway tries to accept again.

/// What a gateway does before it tries to accept the next connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum EdgeAcceptRetry {
  /// It tries again at once.
  AtOnce,
  /// It reports the failure and rests first.
  AfterRest {
    /// Length of the rest in milliseconds.
    millis: u32,
  },
}
