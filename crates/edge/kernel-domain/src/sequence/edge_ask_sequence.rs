// SPDX-License-Identifier: Apache-2.0

//! Order in which an edge device answers the asks of its gateway.

/// Tells which message of a gateway a message of the edge device can answer.
///
/// The wire has no correlation identifier, so a device answers the asks of one target in the order in
/// which it got them. The gateway numbers messages as it accepts them. It sends and evicts them from
/// the front of its queue, so the queue always holds the messages accepted last, and its length tells
/// which messages have left it.
///
/// An ask keeps its place after it has ended, for instance by its timeout, because the device still
/// answers it. Its late answer would otherwise go to the next ask. Only a new connection takes the place
/// away: messages of the earlier connection may be lost, and an ended ask would then take the answer of
/// every later one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EdgeAskSequence {
  accepted: u64,
  /// Number of the first message that did not leave the queue before the current connection.
  first_of_connection: u64,
}

impl EdgeAskSequence {
  /// Creates the sequence of a gateway that has not accepted a message yet.
  #[must_use]
  pub const fn new() -> Self {
    Self { accepted: 0, first_of_connection: 0 }
  }

  /// Numbers the next accepted message, starting from zero.
  pub const fn accept(&mut self) -> u64 {
    let number = self.accepted;
    self.accepted = self.accepted.saturating_add(1);
    number
  }

  /// Returns how many of the accepted messages have left the queue, which holds `queued` messages. They
  /// are the ones with a lower number than the result.
  #[must_use]
  pub const fn sent(&self, queued: u64) -> u64 {
    self.accepted.saturating_sub(queued)
  }

  /// Returns the number of the message that the queue has just evicted, now that it holds `queued`
  /// messages, or `None` if none can have left it.
  #[must_use]
  pub const fn evicted(&self, queued: u64) -> Option<u64> {
    let sent = self.sent(queued);
    if sent == 0 {
      None
    } else {
      Some(sent - 1)
    }
  }

  /// Records that a new connection takes over after `sent` messages have left the queue.
  pub const fn begin_connection(&mut self, sent: u64) {
    self.first_of_connection = sent;
  }

  /// Returns whether the ask with `number` can get the next answer of its target, when `sent` messages
  /// had left the queue before the answer arrived. `ended` tells that nobody waits for it any more.
  #[must_use]
  pub const fn expects_answer(&self, number: u64, sent: u64, ended: bool) -> bool {
    number < sent && (!ended || number >= self.first_of_connection)
  }
}

impl Default for EdgeAskSequence {
  fn default() -> Self {
    Self::new()
  }
}
