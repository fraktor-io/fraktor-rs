// SPDX-License-Identifier: Apache-2.0

//! Timer that only remembers its deadline.

use fraktor_edge_port::EdgeTimerPort;

/// [`EdgeTimerPort`] that never fires by itself. The host reads the deadline and moves its clock.
#[derive(Debug, Default)]
pub struct ArmedDeadline {
  millis: u64,
}

impl ArmedDeadline {
  /// Returns the deadline that was armed last, in milliseconds.
  #[must_use]
  pub const fn millis(&self) -> u64 {
    self.millis
  }
}

impl EdgeTimerPort for ArmedDeadline {
  fn arm(&mut self, deadline_millis: u64) {
    self.millis = deadline_millis;
  }
}
