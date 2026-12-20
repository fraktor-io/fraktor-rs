// SPDX-License-Identifier: Apache-2.0

//! Lifecycle states for an edge session.

/// Connection lifecycle state of an edge session.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum EdgeSessionState {
  /// No active transport link and no pending reconnection attempt.
  Disconnected,
  /// Actively establishing the underlying transport link.
  Connecting,
  /// Transport link is open and the session handshake is in flight.
  Handshaking,
  /// Handshake succeeded and data frames may be exchanged.
  Active,
  /// Waiting for reconnect backoff before initiating the next connection attempt.
  Reconnecting,
}
