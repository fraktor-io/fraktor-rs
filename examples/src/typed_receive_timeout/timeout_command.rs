// SPDX-License-Identifier: Apache-2.0

//! Protocol for the typed receive-timeout example actor.

/// Command handled by the typed receive-timeout actor.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TimeoutCommand {
  /// Updates the receive timeout to the configured extended duration.
  Hello,
  /// Normal message that resets the active receive timeout without changing its duration.
  Ping,
  /// Explicitly cancels any active receive timeout.
  Cancel,
  /// Message delivered when no message arrives within the active receive timeout.
  IdleTimeout,
}
