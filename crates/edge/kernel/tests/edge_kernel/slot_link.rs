// SPDX-License-Identifier: Apache-2.0

//! In-memory link whose transport takes frames from bounded slots.

use std::{cell::RefCell, collections::VecDeque, rc::Rc};

use fraktor_edge_port::{
  frame::{EdgeFrame, EdgeFrameKind},
  EdgeLinkError, EdgeLinkPort,
};

/// Slots for messages, and as many again for control frames.
const SLOTS: usize = 8;

#[derive(Default)]
struct Queues {
  sending: VecDeque<EdgeFrame>,
  arrived: VecDeque<EdgeFrame>,
  dead: bool,
  /// Whether the device has ended its sending side.
  ended: bool,
  /// Frames that the link still hands over in this turn of the host, if limited.
  turn: Option<usize>,
  failed: bool,
}

/// Link that the session holds.
pub(crate) struct SlotLink(Rc<RefCell<Queues>>);

/// Transport of a [`SlotLink`], with the frame numbers of the device.
pub(crate) struct SlotTransport {
  queues: Rc<RefCell<Queues>>,
  seq: u32,
}

impl SlotTransport {
  pub(crate) fn open() -> (Self, SlotLink) {
    let queues = Rc::<RefCell<Queues>>::default();
    (Self { queues: Rc::clone(&queues), seq: 0 }, SlotLink(queues))
  }

  /// Lets the device send its next frame.
  pub(crate) fn send(&mut self, kind: EdgeFrameKind, payload: &[u8]) {
    self.seq += 1;
    self.send_as(self.seq, kind, payload);
  }

  /// Lets the device send a frame with the number `seq`.
  pub(crate) fn send_as(&self, seq: u32, kind: EdgeFrameKind, payload: &[u8]) {
    self.queues.borrow_mut().arrived.push_back(EdgeFrame::new(seq, kind, payload.to_vec()));
  }

  /// Takes the oldest frame of the send queue.
  pub(crate) fn take(&self) -> Option<EdgeFrame> {
    self.queues.borrow_mut().sending.pop_front()
  }

  pub(crate) fn is_idle(&self) -> bool {
    self.queues.borrow().sending.is_empty()
  }

  /// Tells whether the session has given the link up.
  pub(crate) fn is_closed(&self) -> bool {
    self.queues.borrow().dead
  }

  /// Makes the link answer each frame of the session with an error.
  pub(crate) fn fail(&self) {
    self.queues.borrow_mut().failed = true;
  }

  /// Lets the turn of the host end after `frames` more frames, as a link does that gives way to other
  /// work.
  pub(crate) fn end_turn_after(&self, frames: usize) {
    self.queues.borrow_mut().turn = Some(frames);
  }

  /// Ends the sending side of the device. The transport still takes the frames in the send queue.
  pub(crate) fn end_side(&self) {
    self.queues.borrow_mut().ended = true;
  }

  /// Ends the transport. Frames that it has not taken are lost.
  pub(crate) fn die(self) {
    let mut queues = self.queues.borrow_mut();
    queues.dead = true;
    queues.sending.clear();
  }
}

/// The transport of a device that has ended its sending side still writes. Any other one aborts.
impl Drop for SlotLink {
  fn drop(&mut self) {
    let mut queues = self.0.borrow_mut();
    if !queues.ended {
      queues.dead = true;
      queues.sending.clear();
    }
  }
}

impl EdgeLinkPort for SlotLink {
  fn send_frame(&mut self, frame: &EdgeFrame) -> Result<(), EdgeLinkError> {
    let mut queues = self.0.borrow_mut();
    if queues.failed {
      return Err(EdgeLinkError::IoFailure);
    }
    let is_message = |frame: &EdgeFrame| frame.kind() == EdgeFrameKind::Data;
    let taken = queues.sending.iter().filter(|queued| is_message(queued) == is_message(frame)).count();
    if queues.dead || queues.ended || taken >= SLOTS {
      return Err(EdgeLinkError::Backpressure);
    }
    queues.sending.push_back(frame.clone());
    Ok(())
  }

  fn try_recv_frame(&mut self) -> Result<Option<EdgeFrame>, EdgeLinkError> {
    let mut queues = self.0.borrow_mut();
    if queues.turn == Some(0) {
      return Ok(None);
    }
    queues.turn = queues.turn.map(|frames| frames - 1);
    match queues.arrived.pop_front() {
      | None if queues.dead || queues.ended => Err(EdgeLinkError::Closed),
      | arrived => Ok(arrived),
    }
  }

  fn close(&mut self) {
    let mut queues = self.0.borrow_mut();
    queues.dead = true;
    queues.turn = None;
    queues.sending.clear();
  }
}
