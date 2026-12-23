// SPDX-License-Identifier: Apache-2.0

//! Session of one edge device over the connections that it opens.

use alloc::vec::Vec;

use fraktor_edge_domain::{offline::EdgeOfflinePolicy, session::EdgeSessionState, EdgeCreditBudget, EdgeProfile};
use fraktor_edge_port::{EdgeLinkError, EdgeLinkPort};

use crate::{
  link_slot::LinkSlot,
  message::{EdgeMessage, EdgeTellOutcome},
  EdgeGatewayProxy,
};

/// An [`EdgeGatewayProxy`] with the link that it currently uses. It decides when a connection ends.
///
/// The session performs no I/O. Its host opens it with each new link, calls [`Self::exchange`] when
/// frames have arrived or the send queue has run empty, and calls [`Self::close`] when the
/// connection has ended.
///
/// A link whose peer is gone should refuse frames with [`EdgeLinkError::Backpressure`] until the
/// host calls [`Self::close`]. The session then still handles the frames that arrived before the
/// end, and keeps new messages for the next connection.
#[derive(Debug)]
pub struct EdgeGatewaySession<L> {
  proxy: EdgeGatewayProxy,
  link: LinkSlot<L>,
}

impl<L: EdgeLinkPort> EdgeGatewaySession<L> {
  /// Creates a session without a link.
  #[must_use]
  pub const fn new(profile: EdgeProfile, policy: EdgeOfflinePolicy) -> Self {
    Self { proxy: EdgeGatewayProxy::new(profile, policy), link: LinkSlot(None) }
  }

  /// Returns the state of the session with the device.
  #[must_use]
  pub const fn state(&self) -> EdgeSessionState {
    self.proxy.state()
  }

  /// Returns the credits granted by the device.
  #[must_use]
  pub const fn credits(&self) -> EdgeCreditBudget {
    self.proxy.credits()
  }

  /// Returns the number of messages that wait to be sent.
  #[must_use]
  pub fn queued_messages(&self) -> usize {
    self.proxy.queued_messages()
  }

  /// Tells whether the session holds a link. It gives the link up when the connection must end.
  #[must_use]
  pub const fn is_connected(&self) -> bool {
    self.link.0.is_some()
  }

  /// Returns the current link.
  pub const fn link_mut(&mut self) -> Option<&mut L> {
    self.link.0.as_mut()
  }

  /// Ends the current connection, if any, and uses `link` from now on.
  pub fn open(&mut self, link: L) {
    self.end();
    self.link.0 = Some(link);
  }

  /// Handles the frames that have arrived, sends messages that wait, gives the device credit for
  /// what it sent, and returns the messages for the cluster.
  ///
  /// A frame that arrives twice, exceeds the credits of the device, or needs a reply for which the
  /// send queue has no room costs only that frame. Any other error ends the connection. Messages
  /// that wait then stay for the next one.
  #[must_use = "the returned messages are lost unless the host delivers them"]
  pub fn exchange(&mut self) -> Vec<EdgeMessage> {
    let polled = loop {
      match self.proxy.poll_link(&mut self.link) {
        | Err(error) if !ends_connection(error) => {},
        | polled => break polled.map(drop),
      }
    };
    let delivered = self.proxy.drain_delivered();
    if polled.and_then(|()| self.grant_credits()).is_err_and(ends_connection) {
      self.end();
    }
    delivered
  }

  /// Sends `message`, or keeps it until it can be sent. See [`EdgeGatewayProxy::tell`] for a full
  /// queue.
  ///
  /// A link that fails here ends its connection, and the message waits for the next one.
  ///
  /// # Errors
  /// Returns [`EdgeLinkError::FrameTooLarge`] if the message does not fit a frame. It is then neither
  /// sent nor queued.
  pub fn tell(&mut self, message: &EdgeMessage) -> Result<EdgeTellOutcome, EdgeLinkError> {
    match self.proxy.tell(message, &mut self.link) {
      | Err(EdgeLinkError::Closed | EdgeLinkError::IoFailure) => {
        self.end();
        self.proxy.tell(message, &mut self.link)
      },
      | told => told,
    }
  }

  /// Gives the link up after its connection has ended, and returns the messages that arrived before.
  #[must_use = "the returned messages are lost unless the host delivers them"]
  pub fn close(&mut self) -> Vec<EdgeMessage> {
    let delivered = self.exchange();
    self.end();
    delivered
  }

  /// Gives the link up for good, and returns the messages that were never sent.
  #[must_use = "the returned messages are lost unless the host sends them to dead letters"]
  pub fn stop(&mut self) -> Vec<EdgeMessage> {
    self.end();
    self.proxy.drain_queued()
  }

  fn grant_credits(&mut self) -> Result<(), EdgeLinkError> {
    if self.proxy.state() == EdgeSessionState::Active {
      self.proxy.grant_credits(u16::MAX, &mut self.link)?;
    }
    Ok(())
  }

  /// The proxy refuses the report when no session was active, and then there is nothing to end.
  fn end(&mut self) {
    self.link.close();
    self.proxy.on_peer_disconnected().unwrap_or_default();
  }
}

/// Tells whether the device can no longer be served after `error`.
const fn ends_connection(error: EdgeLinkError) -> bool {
  match error {
    | EdgeLinkError::Backpressure | EdgeLinkError::DuplicateFrame => false,
    | EdgeLinkError::Closed
    | EdgeLinkError::FrameTooLarge
    | EdgeLinkError::MalformedFrame
    | EdgeLinkError::IoFailure => true,
  }
}
