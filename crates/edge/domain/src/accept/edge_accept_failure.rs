// SPDX-License-Identifier: Apache-2.0

//! Why a gateway could not accept a connection.

use super::EdgeAcceptRetry;

/// Rest after a failure of the listener, in milliseconds.
const REST_MILLIS: u32 = 100;

/// Reason why the operating system has not handed a connection over.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum EdgeAcceptFailure {
  /// The device has given up the connection that was next. The one behind it may be fine.
  ConnectionAborted,
  /// The listener itself fails, for example without a free file descriptor. The next try fails too
  /// until that changes.
  Listener,
}

impl EdgeAcceptFailure {
  /// Decides when to try again.
  ///
  /// A failed listener stays ready, so without a rest the gateway would try again for ever and never
  /// let go of its thread.
  #[must_use]
  pub const fn retry(self) -> EdgeAcceptRetry {
    match self {
      | Self::ConnectionAborted => EdgeAcceptRetry::AtOnce,
      | Self::Listener => EdgeAcceptRetry::AfterRest { millis: REST_MILLIS },
    }
  }
}
