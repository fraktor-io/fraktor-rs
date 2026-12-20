// SPDX-License-Identifier: Apache-2.0

//! Pure deterministic transition table for edge sessions.

use super::{EdgeSessionError, EdgeSessionEvent, EdgeSessionState};

/// Stateless transition evaluator for [`EdgeSessionState`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EdgeSessionTransition;

impl EdgeSessionTransition {
  /// Computes the next [`EdgeSessionState`] for `(state, event)`.
  ///
  /// This function is total, deterministic, and panic-free.
  ///
  /// # Errors
  /// Returns [`EdgeSessionError::InvalidTransition`] when `event` is not permitted in `state`.
  pub const fn next_state(
    state: EdgeSessionState,
    event: EdgeSessionEvent,
  ) -> Result<EdgeSessionState, EdgeSessionError> {
    match (state, event) {
      | (EdgeSessionState::Disconnected, EdgeSessionEvent::ConnectRequested) => Ok(EdgeSessionState::Connecting),
      | (EdgeSessionState::Connecting, EdgeSessionEvent::LinkOpened) => Ok(EdgeSessionState::Handshaking),
      | (EdgeSessionState::Connecting, EdgeSessionEvent::LinkClosed) => Ok(EdgeSessionState::Reconnecting),
      | (EdgeSessionState::Handshaking, EdgeSessionEvent::HandshakeAccepted) => Ok(EdgeSessionState::Active),
      | (EdgeSessionState::Handshaking, EdgeSessionEvent::HandshakeRejected) => Ok(EdgeSessionState::Disconnected),
      | (EdgeSessionState::Handshaking, EdgeSessionEvent::LinkClosed) => Ok(EdgeSessionState::Reconnecting),
      | (EdgeSessionState::Active, EdgeSessionEvent::LinkClosed) => Ok(EdgeSessionState::Reconnecting),
      | (EdgeSessionState::Reconnecting, EdgeSessionEvent::BackoffElapsed) => Ok(EdgeSessionState::Connecting),
      | _ => Err(EdgeSessionError::InvalidTransition { state, event }),
    }
  }
}
