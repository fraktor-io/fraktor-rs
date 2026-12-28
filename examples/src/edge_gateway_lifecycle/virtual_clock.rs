// SPDX-License-Identifier: Apache-2.0

//! Clock that moves only when the example sets it.

use fraktor_edge_port::EdgeClockPort;

/// Virtual [`EdgeClockPort`] that starts at zero, so that reconnect delays need no real waiting.
#[derive(Debug, Default)]
pub struct VirtualClock {
  now_millis: u64,
}

impl VirtualClock {
  /// Moves the clock to `now_millis`.
  pub fn set(&mut self, now_millis: u64) {
    self.now_millis = now_millis;
  }
}

impl EdgeClockPort for VirtualClock {
  fn now_millis(&self) -> u64 {
    self.now_millis
  }
}
