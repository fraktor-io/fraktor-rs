// SPDX-License-Identifier: Apache-2.0

//! What the connection tasks tell the gateway actor.

use tokio::sync::OwnedSemaphorePermit;

use super::TokioEdgeLink;

/// Reason for the actor to look at its links.
pub(crate) enum LinkEvent {
  /// A connection has delivered its first frame. The next one is offered once the actor has dropped
  /// the permit.
  Opened(TokioEdgeLink, OwnedSemaphorePermit),
  /// Frames have arrived, the send queue has room again, or a connection has ended.
  Ready,
}
