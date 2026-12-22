// SPDX-License-Identifier: Apache-2.0

//! Virtual clock and timer.

use fraktor_edge_port::{EdgeClockPort, EdgeTimerPort};

/// Clock that moves only when a test sets it.
#[derive(Default)]
pub(crate) struct TestClock(pub(crate) u64);

impl EdgeClockPort for TestClock {
  fn now_millis(&self) -> u64 {
    self.0
  }
}

/// Timer that remembers the armed deadline and never fires by itself.
#[derive(Default)]
pub(crate) struct TestTimer(pub(crate) u64);

impl EdgeTimerPort for TestTimer {
  fn arm(&mut self, deadline_millis: u64) {
    self.0 = deadline_millis;
  }
}
