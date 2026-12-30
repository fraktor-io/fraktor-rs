// SPDX-License-Identifier: Apache-2.0

use alloc::boxed::Box;

use fraktor_actor_kernel::kernel::{executor::ShardBoundary, sync::Arc};
use fraktor_actor_port::WakeSignal;

use super::NoStdWakeSignal;

/// Single-context `ShardBoundary` for `no_std` targets.
pub struct NoStdBoundary {
  wake_signal: Arc<dyn WakeSignal>,
}

impl NoStdBoundary {
  /// Creates a new `no_std` boundary with its own wake signal.
  #[must_use]
  pub fn new() -> Self {
    let wake_signal: Arc<dyn WakeSignal> = Arc::from(Box::new(NoStdWakeSignal::new()) as Box<dyn WakeSignal>);
    Self { wake_signal }
  }
}

impl Default for NoStdBoundary {
  fn default() -> Self {
    Self::new()
  }
}

impl ShardBoundary for NoStdBoundary {
  fn reentry_context_id(&self) -> Option<usize> {
    Some(0)
  }

  fn wake_signal(&self) -> Option<Arc<dyn WakeSignal>> {
    Some(Arc::clone(&self.wake_signal))
  }

  fn close(&self) {
    self.wake_signal.notify();
  }
}
