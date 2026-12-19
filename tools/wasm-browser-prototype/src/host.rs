// SPDX-License-Identifier: Apache-2.0
//! What the adapter asks of the JavaScript host.

use core::time::Duration;

/// The single-threaded host: its clock, its timers and its event loop.
pub trait Host: Send + Sync {
  /// Monotonic time since the host started; never moves backwards.
  fn now(&self) -> Duration;

  /// Arms a host timer that calls [`HostWakeSignal::on_timer`](crate::HostWakeSignal::on_timer)
  /// with `token` after `after`.
  fn set_timer(&self, token: u32, after: Duration);

  /// Cancels the timer of `token` if it has not fired.
  fn clear_timer(&self, token: u32);

  /// Asks the host to call [`Driver::pump`](crate::Driver::pump) on a later
  /// turn of its event loop, never from inside this call.
  fn request_pump(&self);
}
