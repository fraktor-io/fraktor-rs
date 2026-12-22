// SPDX-License-Identifier: Apache-2.0

//! Monotonic [`Clock`] implementation backed by an [`EmbassyHost`](crate::EmbassyHost).

use core::{fmt, time::Duration};

use fraktor_actor_kernel::kernel::sync::Arc;
use fraktor_actor_port::Clock;

use crate::EmbassyHost;

/// Monotonic [`Clock`] adapter reading elapsed time from an [`EmbassyHost`].
///
/// Used by supervision restart windows (`within_time_range`) and system time
/// queries without coupling `fraktor-actor-kernel` to a specific board timer
/// peripheral.
#[derive(Clone)]
pub struct EmbassyClock {
  host: Arc<dyn EmbassyHost>,
}

impl EmbassyClock {
  /// Creates a monotonic clock backed by `host`.
  #[must_use]
  pub fn new(host: Arc<dyn EmbassyHost>) -> Self {
    Self { host }
  }
}

impl Clock for EmbassyClock {
  fn monotonic(&self) -> Duration {
    self.host.now()
  }
}

impl fmt::Debug for EmbassyClock {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.debug_struct("EmbassyClock").finish_non_exhaustive()
  }
}
