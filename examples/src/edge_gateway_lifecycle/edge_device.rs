// SPDX-License-Identifier: Apache-2.0

//! Host of one edge device.

use std::{io, mem};

use fraktor_edge::EdgeConfig;
use fraktor_edge_kernel::{
  message::{EdgeMessage, EdgeTellOutcome},
  EdgeClientBridge,
};
use fraktor_edge_port::{EdgeLinkError, EdgeLinkPort};

use super::{ArmedDeadline, MemoryLink, VirtualClock};

/// Edge device that drives an [`EdgeClientBridge`] over a [`MemoryLink`].
#[derive(Debug)]
pub struct EdgeDevice {
  bridge: EdgeClientBridge,
  link: MemoryLink,
  /// Whether the device has a connection whose end the bridge has not been told.
  connected: bool,
  timer: ArmedDeadline,
  /// Messages taken from the link that [`Self::poll`] has not returned yet.
  received: Vec<EdgeMessage>,
}

impl EdgeDevice {
  /// Creates a device that is not connected.
  #[must_use]
  pub fn new(config: EdgeConfig) -> Self {
    Self {
      bridge: EdgeClientBridge::new(config.profile(), config.offline_policy()),
      link: MemoryLink::disconnected(),
      connected: false,
      timer: ArmedDeadline::default(),
      received: Vec::new(),
    }
  }

  /// Returns the name of the session state as the device sees it.
  #[must_use]
  pub fn state(&self) -> String {
    format!("{:?}", self.bridge.state())
  }

  /// Returns the number of messages that wait for the next session.
  #[must_use]
  pub fn queued_messages(&self) -> usize {
    self.bridge.queued_messages()
  }

  /// Returns the time at which the device wants [`Self::reconnect`] to be called.
  #[must_use]
  pub const fn deadline_millis(&self) -> u64 {
    self.timer.millis()
  }

  /// Dials the gateway for the first time and returns the gateway's end of the link, which already
  /// holds the handshake.
  ///
  /// # Errors
  /// Returns an error if the device has already started connecting.
  pub fn connect(&mut self, clock: &VirtualClock) -> io::Result<MemoryLink> {
    self.bridge.connect(clock, &mut self.timer).map_err(io::Error::other)?;
    self.dial()?.ok_or_else(|| io::ErrorKind::NotConnected.into())
  }

  /// Dials again once the reconnect delay has passed, and returns `None` before that.
  ///
  /// Frames that have arrived are handled first, so an answered handshake is not given up.
  ///
  /// # Errors
  /// Returns an error if a frame cannot be handled, or if the bridge refuses the deadline or the new
  /// link.
  pub fn reconnect(&mut self, clock: &VirtualClock) -> io::Result<Option<MemoryLink>> {
    self.receive(clock)?;
    self.bridge.on_deadline(clock, &mut self.timer, &mut self.link).map_err(io::Error::other)?;
    // The bridge has closed the link of an attempt that ran out of time.
    self.connected &= self.link.is_open();
    self.dial()
  }

  /// Loses the connection, as a device does that leaves radio range. [`Self::poll`] still returns the
  /// messages that arrived before.
  ///
  /// # Errors
  /// Returns an error if the device has no connection to lose, or if a frame that arrived before
  /// cannot be handled. The connection has ended in both cases.
  pub fn lose_link(&mut self, clock: &VirtualClock) -> io::Result<()> {
    self.link.close();
    let arrived = self.take_arrived();
    self.connected = false;
    self.bridge.on_link_closed(clock, &mut self.timer).map_err(io::Error::other)?;
    match arrived {
      | Ok(()) | Err(EdgeLinkError::Closed) => Ok(()),
      | Err(error) => Err(io::Error::other(error)),
    }
  }

  /// Sends `message` to the gateway, or keeps it while the device is offline.
  ///
  /// # Errors
  /// Returns the error of [`EdgeClientBridge::tell`]. The message is then neither sent nor kept.
  pub fn tell(&mut self, message: &EdgeMessage) -> Result<EdgeTellOutcome, EdgeLinkError> {
    self.bridge.tell(message, &mut self.link)
  }

  /// Handles the frames from the gateway, gives it credit again, and returns the messages received.
  ///
  /// A credit grant that does not fit the send queue is made up for by a later call.
  ///
  /// # Errors
  /// Returns an error if a frame cannot be handled. The messages received so far are then returned by
  /// the next call. The end of the connection is not an error: it starts the reconnect delay.
  pub fn poll(&mut self, clock: &VirtualClock) -> io::Result<Vec<EdgeMessage>> {
    self.receive(clock)?;
    match self.bridge.grant_credits(u16::MAX, &mut self.link) {
      // The bridge answers `Closed` while no session is active, and then there is no credit to give.
      | Ok(_) | Err(EdgeLinkError::Backpressure | EdgeLinkError::Closed) => {},
      | Err(error) => return Err(io::Error::other(error)),
    }
    Ok(mem::take(&mut self.received))
  }

  /// Handles the frames that have arrived, and starts the reconnect delay if the connection has ended.
  /// Without a connection it does nothing, so the end is reported to the bridge only once.
  fn receive(&mut self, clock: &VirtualClock) -> io::Result<()> {
    if !self.connected {
      return Ok(());
    }
    match self.take_arrived() {
      | Ok(()) => Ok(()),
      | Err(EdgeLinkError::Closed) => self.lose_link(clock),
      | Err(error) => Err(io::Error::other(error)),
    }
  }

  /// Moves the messages that have arrived to `received`. A reply that does not fit the send queue
  /// costs only the frame that asked for it.
  fn take_arrived(&mut self) -> Result<(), EdgeLinkError> {
    let polled = loop {
      match self.bridge.poll_link(&mut self.link) {
        | Err(EdgeLinkError::Backpressure) => {},
        | polled => break polled.map(drop),
      }
    };
    self.received.append(&mut self.bridge.drain_received());
    polled
  }

  /// Opens a new link if the bridge waits for one, and otherwise keeps the current link.
  fn dial(&mut self) -> io::Result<Option<MemoryLink>> {
    let (mut device_end, gateway_end) = MemoryLink::pair();
    match self.bridge.on_link_opened(&mut device_end) {
      | Ok(()) => {
        self.link = device_end;
        self.connected = true;
        Ok(Some(gateway_end))
      },
      | Err(EdgeLinkError::Closed) => Ok(None),
      | Err(error) => Err(io::Error::other(error)),
    }
  }
}
