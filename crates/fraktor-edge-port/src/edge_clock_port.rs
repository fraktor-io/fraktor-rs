// SPDX-License-Identifier: Apache-2.0

//! Monotonic millisecond clock port for `fraktor-edge`.

/// Source of monotonic millisecond timestamps, from which session deadlines are computed.
pub trait EdgeClockPort {
  /// Returns the current monotonic time in milliseconds.
  fn now_millis(&self) -> u64;
}
