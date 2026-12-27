// SPDX-License-Identifier: Apache-2.0

use std::time::Duration;

/// What the operating system has charged to this process so far.
#[derive(Clone, Copy, Debug)]
pub(super) struct ProcessUsage {
  pub user:        Duration,
  pub system:      Duration,
  pub max_rss_kib: u64,
}

#[cfg(all(any(target_os = "linux", target_os = "macos"), target_pointer_width = "64"))]
mod posix {
  use std::{
    ffi::{c_int, c_long},
    io::Error,
    mem::MaybeUninit,
    time::Duration,
  };

  use super::ProcessUsage;

  #[cfg(target_os = "linux")]
  type Microseconds = c_long;
  #[cfg(target_os = "macos")]
  type Microseconds = c_int;

  /// `ru_maxrss` is in KiB on Linux and in bytes on macOS.
  #[cfg(target_os = "linux")]
  const MAX_RSS_UNITS_PER_KIB: u64 = 1;
  #[cfg(target_os = "macos")]
  const MAX_RSS_UNITS_PER_KIB: u64 = 1024;

  const RUSAGE_SELF: c_int = 0;

  #[repr(C)]
  struct TimeVal {
    seconds:      c_long,
    microseconds: Microseconds,
  }

  /// `struct rusage` of 64-bit Linux and macOS.
  #[repr(C)]
  struct RUsage {
    user:     TimeVal,
    system:   TimeVal,
    max_rss:  c_long,
    /// The 13 counters after `ru_maxrss`, and the 16 words musl reserves.
    _ignored: [c_long; 13 + 16],
  }

  extern "C" {
    fn getrusage(who: c_int, usage: *mut RUsage) -> c_int;
  }

  impl TimeVal {
    fn duration(&self) -> Duration {
      Duration::from_secs(self.seconds as u64) + Duration::from_micros(self.microseconds as u64)
    }
  }

  pub(super) fn read() -> Result<ProcessUsage, String> {
    let mut usage = MaybeUninit::<RUsage>::zeroed();
    // SAFETY: `usage` is writable and at least as large as the platform's `struct rusage`.
    if unsafe { getrusage(RUSAGE_SELF, usage.as_mut_ptr()) } != 0 {
      return Err(format!("getrusage: {}", Error::last_os_error()));
    }
    // SAFETY: every field is an integer, for which zeroed memory is a valid value.
    let usage = unsafe { usage.assume_init() };
    Ok(ProcessUsage {
      user:        usage.user.duration(),
      system:      usage.system.duration(),
      max_rss_kib: usage.max_rss as u64 / MAX_RSS_UNITS_PER_KIB,
    })
  }
}

#[cfg(not(all(any(target_os = "linux", target_os = "macos"), target_pointer_width = "64")))]
mod posix {
  use super::ProcessUsage;

  pub(super) fn read() -> Result<ProcessUsage, String> {
    Err("resource_compare reads CPU time and RSS only on 64-bit Linux and macOS".into())
  }
}

impl ProcessUsage {
  pub fn read() -> Self {
    posix::read().unwrap_or_else(|error| panic!("{error}"))
  }
}
