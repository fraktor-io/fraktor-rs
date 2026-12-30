// SPDX-License-Identifier: Apache-2.0

//! The adaptor-std of the link check. It knows the port and nothing else:
//! not the kernel, and not the bundle.

use std::time::{Duration, Instant};

mod std_execution_host;

pub use std_execution_host::StdExecutionHost;

/// The clock of the platform, as the real `SystemClock`.
pub struct SystemClock {
  started: Instant,
}

impl SystemClock {
  /// A clock that starts now.
  pub fn new() -> Self {
    Self { started: Instant::now() }
  }

  /// The time since the clock started.
  pub fn monotonic(&self) -> Duration {
    self.started.elapsed()
  }
}

impl Default for SystemClock {
  fn default() -> Self {
    Self::new()
  }
}
