// SPDX-License-Identifier: Apache-2.0

//! Session of one edge device over the connections that it opens.

use alloc::vec::Vec;

use fraktor_edge_kernel_domain::{
  offline::EdgeOfflinePolicy, session::EdgeSessionState, EdgeCreditBudget, EdgeProfile,
};
use fraktor_edge_port::{
  frame::{EdgeFrame, EdgeFrameKind},
  EdgeLinkError, EdgeLinkPort,
};

use crate::{
  flow::SessionOffer,
  link_slot::LinkSlot,
  message::{EdgeMessage, EdgeTellOutcome},
  EdgeGatewayProxy,
};

/// An [`EdgeGatewayProxy`] with the link that it currently uses. It decides when a connection ends.
///
/// The session performs no I/O. Its host opens it with each new link once the first frame has
/// arrived, and calls [`Self::exchange`] when more frames have arrived, the send queue has run
/// empty, or the connection has ended.
///
/// A link whose connection has ended should refuse frames with [`EdgeLinkError::Backpressure`],
/// hand over the frames that arrived before the end, and only then report
/// [`EdgeLinkError::Closed`]. The session then delivers those frames and keeps new messages for the
/// next connection. It holds on to the link without closing it, because a device that has ended only
/// its sending side still gets the frames that the link has accepted. The next connection ends that.
/// An earlier link that ends late cannot affect the current one, because only the link itself reports
/// its end.
#[derive(Debug)]
pub struct EdgeGatewaySession<L> {
  proxy: EdgeGatewayProxy,
  link: LinkSlot<L>,
}

impl<L: EdgeLinkPort> EdgeGatewaySession<L> {
  /// Creates a session without a link.
  #[must_use]
  pub const fn new(profile: EdgeProfile, policy: EdgeOfflinePolicy) -> Self {
    Self { proxy: EdgeGatewayProxy::new(profile, policy), link: LinkSlot::empty() }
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
    self.link.link.is_some()
  }

  /// Returns the current link.
  pub const fn link_mut(&mut self) -> Option<&mut L> {
    self.link.link.as_mut()
  }

  /// Uses `link` from now on if its first frame opens a session. Otherwise closes `link` and leaves
  /// the current connection as it is.
  ///
  /// A device that has lost its connection may come back before the host has noticed the loss, so the
  /// new link takes the place of the current one, which is closed. The messages that the current link
  /// still hands over are returned. Frames that an earlier link had yet to write are lost. Messages
  /// that wait are sent over the new link only.
  #[must_use = "the returned messages are lost unless the host delivers them"]
  pub fn open(&mut self, mut link: L) -> Vec<EdgeMessage> {
    let Some(handshake) = received_handshake(&mut link) else {
      link.close();
      return Vec::new();
    };
    if let Some(current) = self.link_mut() {
      current.close();
    }
    let delivered = self.exchange();
    self.end();
    self.link.fill(link);
    if self.proxy.on_inbound(&handshake, &mut self.link).is_err_and(ends_connection) {
      self.end();
    }
    delivered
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
    if polled == Err(EdgeLinkError::Closed) {
      self.link.finish();
      self.disconnect();
    } else if polled.and_then(|()| self.grant_credits()).is_err_and(ends_connection) {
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

  /// Gives the link up for good, and returns the messages that were never sent.
  ///
  /// The link is dropped without being closed, so the transport aborts the connection. A link whose
  /// device has ended its sending side still gets its accepted frames written.
  #[must_use = "the returned messages are lost unless the host sends them to dead letters"]
  pub fn stop(&mut self) -> Vec<EdgeMessage> {
    self.link = LinkSlot::empty();
    self.disconnect();
    self.proxy.drain_queued()
  }

  fn grant_credits(&mut self) -> Result<(), EdgeLinkError> {
    if self.proxy.state() == EdgeSessionState::Active {
      self.proxy.grant_credits(u16::MAX, &mut self.link)?;
    }
    Ok(())
  }

  fn end(&mut self) {
    self.link.close();
    self.disconnect();
  }

  /// The proxy refuses the report when no session was active, and then there is nothing to end.
  fn disconnect(&mut self) {
    self.proxy.on_peer_disconnected().unwrap_or_default();
  }
}

/// Returns the first frame of `link` if it opens a session.
fn received_handshake(link: &mut impl EdgeLinkPort) -> Option<EdgeFrame> {
  link
    .try_recv_frame()
    .ok()
    .flatten()
    .filter(|frame| frame.kind() == EdgeFrameKind::Handshake && SessionOffer::decode(frame.payload()).is_ok())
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
