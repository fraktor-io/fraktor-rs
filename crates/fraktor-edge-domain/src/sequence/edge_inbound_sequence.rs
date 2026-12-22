// SPDX-License-Identifier: Apache-2.0

//! Deduplication state of the frames received over one link.

use super::EdgeSequence;

/// Remembers the newest frame accepted over a link and admits only newer ones.
///
/// A new link starts from [`Self::new`], because the peer may have restarted its numbering.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EdgeInboundSequence {
  last: Option<EdgeSequence>,
}

impl EdgeInboundSequence {
  /// Creates the state of a link that has not accepted a frame yet.
  #[must_use]
  pub const fn new() -> Self {
    Self { last: None }
  }

  /// Returns the newest accepted sequence number.
  #[must_use]
  pub const fn last(&self) -> Option<EdgeSequence> {
    self.last
  }

  /// Returns `true` when `candidate` is neither a duplicate of an accepted frame nor older than one.
  #[must_use]
  pub const fn admits(&self, candidate: EdgeSequence) -> bool {
    match self.last {
      | None => true,
      | Some(last) => candidate.is_newer_than(last),
    }
  }

  /// Accepts `candidate` when [`Self::admits`] allows it, and returns whether it did.
  pub const fn accept(&mut self, candidate: EdgeSequence) -> bool {
    if self.admits(candidate) {
      self.last = Some(candidate);
      true
    } else {
      false
    }
  }
}

impl Default for EdgeInboundSequence {
  fn default() -> Self {
    Self::new()
  }
}
