// SPDX-License-Identifier: Apache-2.0

//! Error returned for rejected edge session transitions.

use core::{
  error::Error,
  fmt::{Display, Formatter, Result as FmtResult},
};

use super::{EdgeSessionEvent, EdgeSessionState};

/// Error produced when an [`EdgeSessionEvent`] is not valid for the current [`EdgeSessionState`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum EdgeSessionError {
  /// Transition `(state, event)` is forbidden by the edge session state machine.
  InvalidTransition {
    /// State before the rejected event.
    state: EdgeSessionState,
    /// Event that could not be applied.
    event: EdgeSessionEvent,
  },
}

impl Display for EdgeSessionError {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    match self {
      | Self::InvalidTransition { state, event } => {
        write!(f, "invalid edge session transition from {state:?} on {event:?}")
      },
    }
  }
}

impl Error for EdgeSessionError {}
