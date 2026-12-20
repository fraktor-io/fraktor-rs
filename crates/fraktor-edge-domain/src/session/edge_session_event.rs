// SPDX-License-Identifier: Apache-2.0

//! Events driving edge session state transitions.

/// Input event applied to [`super::EdgeSessionState`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum EdgeSessionEvent {
  /// Caller requested starting a connection from the disconnected state.
  ConnectRequested,
  /// Underlying transport link opened and is ready for handshake frames.
  LinkOpened,
  /// Peer accepted the session handshake.
  HandshakeAccepted,
  /// Peer rejected the session handshake.
  HandshakeRejected,
  /// Underlying transport link closed or dropped.
  LinkClosed,
  /// Reconnect backoff timer elapsed and a new connection attempt may begin.
  BackoffElapsed,
}
