// SPDX-License-Identifier: Apache-2.0
//! The CPU time of the calling thread, as `ThreadMXBean.getCurrentThreadCpuTime` on the JVM.

use std::{
  ffi::{c_int, c_long},
  io::Error,
  time::Duration,
};

#[cfg(target_os = "macos")]
const CLOCK_THREAD_CPUTIME_ID: c_int = 16;
#[cfg(not(target_os = "macos"))]
const CLOCK_THREAD_CPUTIME_ID: c_int = 3;

/// `struct timespec` of 64-bit Linux and macOS.
#[repr(C)]
struct TimeSpec {
  seconds: c_long,
  nanoseconds: c_long,
}

extern "C" {
  fn clock_gettime(clock: c_int, time: *mut TimeSpec) -> c_int;
}

pub(super) fn thread_cpu() -> Duration {
  let mut time = TimeSpec { seconds: 0, nanoseconds: 0 };
  // SAFETY: `time` is writable and has the layout of the platform's `struct timespec`.
  let status = unsafe { clock_gettime(CLOCK_THREAD_CPUTIME_ID, &mut time) };
  assert_eq!(status, 0, "clock_gettime: {}", Error::last_os_error());
  Duration::new(time.seconds as u64, time.nanoseconds as u32)
}
