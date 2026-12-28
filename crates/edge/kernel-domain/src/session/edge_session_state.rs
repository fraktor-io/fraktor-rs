// SPDX-License-Identifier: Apache-2.0

//! Lifecycle states for an edge session.

use super::EdgeSessionEvent;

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

impl EdgeSessionState {
  /// Returns the event that the session's armed deadline stands for in this state.
  ///
  /// The deadline retries the connection while reconnecting and gives an attempt up while
  /// connecting or handshaking. It means nothing in the settled states.
  #[must_use]
  pub const fn deadline_event(self) -> Option<EdgeSessionEvent> {
    match self {
      | Self::Reconnecting => Some(EdgeSessionEvent::BackoffElapsed),
      | Self::Connecting | Self::Handshaking => Some(EdgeSessionEvent::LinkClosed),
      | Self::Disconnected | Self::Active => None,
    }
  }
}
