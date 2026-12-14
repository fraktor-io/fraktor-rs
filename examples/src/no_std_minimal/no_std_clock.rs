// SPDX-License-Identifier: Apache-2.0

use core::time::Duration;

use fraktor_actor_kernel::kernel::sync::Arc;
use fraktor_actor_port::Clock;
use spin::Mutex;

/// Monotonic virtual clock backed by a spin lock for `no_std` targets without 64-bit atomics.
#[derive(Clone)]
pub struct NoStdClock {
  elapsed_nanos: Arc<Mutex<u64>>,
}

impl NoStdClock {
  /// Creates a virtual clock starting at zero.
  #[must_use]
  pub fn new() -> Self {
    Self { elapsed_nanos: Arc::new(Mutex::new(0)) }
  }

  /// Advances the virtual clock by `delta`.
  pub fn advance(&self, delta: Duration) {
    let mut guard = self.elapsed_nanos.lock();
    let delta_nanos = u64::try_from(delta.as_nanos()).unwrap_or(u64::MAX);
    *guard = guard.saturating_add(delta_nanos);
  }
}

impl Default for NoStdClock {
  fn default() -> Self {
    Self::new()
  }
}

impl Clock for NoStdClock {
  fn monotonic(&self) -> Duration {
    Duration::from_nanos(*self.elapsed_nanos.lock())
  }
}
