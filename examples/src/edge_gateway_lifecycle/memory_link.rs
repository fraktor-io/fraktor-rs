// SPDX-License-Identifier: Apache-2.0

//! In-memory transport between one device and the gateway.

use std::{
  cell::{Cell, RefCell},
  collections::VecDeque,
  rc::Rc,
};

use fraktor_edge_port::{frame::EdgeFrame, EdgeLinkError, EdgeLinkPort};

type Frames = Rc<RefCell<VecDeque<EdgeFrame>>>;

/// One end of an in-memory connection. Closing or dropping either end ends the connection for both.
#[derive(Debug)]
pub struct MemoryLink {
  outbound: Frames,
  inbound: Frames,
  open: Rc<Cell<bool>>,
}

impl MemoryLink {
  /// Opens a connection and returns its two ends.
  #[must_use]
  pub fn pair() -> (Self, Self) {
    let (up, down, open) = (Frames::default(), Frames::default(), Rc::new(Cell::new(true)));
    let near = Self { outbound: Rc::clone(&up), inbound: Rc::clone(&down), open: Rc::clone(&open) };
    (near, Self { outbound: down, inbound: up, open })
  }

  /// Returns a link that has no connection.
  #[must_use]
  pub fn disconnected() -> Self {
    Self { outbound: Frames::default(), inbound: Frames::default(), open: Rc::new(Cell::new(false)) }
  }

  /// Tells whether the connection still carries frames.
  #[must_use]
  pub fn is_open(&self) -> bool {
    self.open.get()
  }
}

impl EdgeLinkPort for MemoryLink {
  /// An ended connection refuses frames with `Backpressure`, so the session keeps the message.
  fn send_frame(&mut self, frame: &EdgeFrame) -> Result<(), EdgeLinkError> {
    if !self.is_open() {
      return Err(EdgeLinkError::Backpressure);
    }
    self.outbound.borrow_mut().push_back(frame.clone());
    Ok(())
  }

  /// Hands over the frames that arrived before the end, and only then reports the end.
  fn try_recv_frame(&mut self) -> Result<Option<EdgeFrame>, EdgeLinkError> {
    match self.inbound.borrow_mut().pop_front() {
      | None if !self.is_open() => Err(EdgeLinkError::Closed),
      | received => Ok(received),
    }
  }

  fn close(&mut self) {
    self.open.set(false);
  }

  fn queued_outbound_frames(&self) -> usize {
    self.outbound.borrow().len()
  }
}

impl Drop for MemoryLink {
  fn drop(&mut self) {
    self.close();
  }
}
