// SPDX-License-Identifier: Apache-2.0

//! In-memory link.

use std::{cell::RefCell, collections::VecDeque, rc::Rc};

use fraktor_edge_kernel::{EdgeClientBridge, EdgeGatewayProxy};
use fraktor_edge_port::{
  frame::{EdgeFrame, EdgeFrameKind},
  EdgeLinkError, EdgeLinkPort,
};

type Wire = Rc<RefCell<VecDeque<EdgeFrame>>>;

/// One end of an in-memory link.
pub(crate) struct TestLink {
  outbound: Wire,
  inbound: Wire,
  received: Vec<EdgeFrame>,
  pub(crate) closed: bool,
  /// Error that every send returns while it is set.
  pub(crate) send_failure: Option<EdgeLinkError>,
  /// Optional link-level send queue capacity, which may be smaller than `max_outbound_queue`.
  pub(crate) send_capacity: Option<usize>,
}

impl TestLink {
  pub(crate) fn pair() -> (Self, Self) {
    let (up, down) = (Wire::default(), Wire::default());
    (Self::new(Rc::clone(&up), Rc::clone(&down)), Self::new(down, up))
  }

  fn new(outbound: Wire, inbound: Wire) -> Self {
    Self { outbound, inbound, received: Vec::new(), closed: false, send_failure: None, send_capacity: None }
  }

  /// Takes the frame that this end sent first and the other end has not received.
  pub(crate) fn take_sent(&self) -> Option<EdgeFrame> {
    self.outbound.borrow_mut().pop_front()
  }

  /// Returns the newest frame of `kind` that this end has received.
  pub(crate) fn last_received(&self, kind: EdgeFrameKind) -> Option<EdgeFrame> {
    self.received.iter().rev().find(|frame| frame.kind() == kind).cloned()
  }
}

impl EdgeLinkPort for TestLink {
  fn send_frame(&mut self, frame: &EdgeFrame) -> Result<(), EdgeLinkError> {
    match self.send_failure {
      | Some(error) => Err(error),
      | None => {
        let mut outbound = self.outbound.borrow_mut();
        if self.send_capacity.is_some_and(|capacity| outbound.len() >= capacity) {
          return Err(EdgeLinkError::Backpressure);
        }
        outbound.push_back(frame.clone());
        Ok(())
      },
    }
  }

  fn try_recv_frame(&mut self) -> Result<Option<EdgeFrame>, EdgeLinkError> {
    let frame = self.inbound.borrow_mut().pop_front();
    self.received.extend(frame.clone());
    Ok(frame)
  }

  fn close(&mut self) {
    self.closed = true;
  }

  fn queued_outbound_frames(&self) -> usize {
    self.outbound.borrow().len()
  }
}

/// Lets both ends handle frames until none is left on the link.
pub(crate) fn exchange(
  client: &mut EdgeClientBridge,
  client_link: &mut TestLink,
  gateway: &mut EdgeGatewayProxy,
  gateway_link: &mut TestLink,
) -> Result<(), EdgeLinkError> {
  while gateway.poll_link(gateway_link)? + client.poll_link(client_link)? > 0 {}
  Ok(())
}
