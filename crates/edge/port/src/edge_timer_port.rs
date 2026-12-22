// SPDX-License-Identifier: Apache-2.0

//! One-shot deadline timer port for `fraktor-edge`.

/// Single deadline slot on the timeline of [`crate::EdgeClockPort`].
///
/// A session waits for one thing at a time, so one slot is enough and nothing has to be cancelled.
/// An implementation may fire early or more than once. The kernel checks the clock and ignores a
/// deadline that means nothing any more.
pub trait EdgeTimerPort {
  /// Requests a wake-up once [`crate::EdgeClockPort::now_millis`] reaches `deadline_millis`,
  /// replacing the deadline armed before.
  fn arm(&mut self, deadline_millis: u64);
}
