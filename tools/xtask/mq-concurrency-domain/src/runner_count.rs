// SPDX-License-Identifier: Apache-2.0
//! Online `fraktor-mq` runners as one control cycle has counted them so far.

/// Online `fraktor-mq` runners as one control cycle has counted them so far (#2494).
///
/// The runners are ephemeral. Each one unregisters after a job and registers again, so a count
/// during that gap is too low although no machine is lost. A gap only ever hides runners, so the
/// highest count of a cycle is the closest to the real pool.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RunnerCount {
  /// The first count of the cycle.
  First {
    /// Online runners.
    online: u32,
  },
  /// The cycle counted again, because the first count was too low for the current concurrency.
  Recounted {
    /// Highest number of online runners in any count of the cycle, the first one included.
    peak_online:  u32,
    /// Seconds on a monotonic clock from the end of the first count to the start of the latest.
    elapsed_secs: u32,
  },
}

impl RunnerCount {
  /// Highest number of online runners in any count so far.
  pub const fn peak_online(self) -> u32 {
    match self {
      | Self::First { online } => online,
      | Self::Recounted { peak_online, .. } => peak_online,
    }
  }

  /// Adds a further count, which started `elapsed_secs` after the first one ended.
  pub const fn recounted(self, online: u32, elapsed_secs: u32) -> Self {
    let peak = self.peak_online();
    Self::Recounted { peak_online: if online > peak { online } else { peak }, elapsed_secs }
  }
}
