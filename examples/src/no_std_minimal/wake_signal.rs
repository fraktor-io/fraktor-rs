// SPDX-License-Identifier: Apache-2.0

use core::{
  sync::atomic::{AtomicBool, Ordering},
  time::Duration,
};

use fraktor_actor_port::WakeSignal;

/// Non-blocking wake signal for cooperative `no_std` polling loops.
pub struct NoStdWakeSignal {
  raised: AtomicBool,
}

impl NoStdWakeSignal {
  /// Creates a lowered wake signal.
  #[must_use]
  pub const fn new() -> Self {
    Self { raised: AtomicBool::new(false) }
  }
}

impl Default for NoStdWakeSignal {
  fn default() -> Self {
    Self::new()
  }
}

impl WakeSignal for NoStdWakeSignal {
  fn notify(&self) {
    self.raised.store(true, Ordering::Release);
  }

  /// Lowers the signal and returns at once, without waiting up to `max`.
  ///
  /// The `WakeSignal` contract asks a wait to sleep until a raise or until `max` has passed. This
  /// example has neither a second thread nor an interrupt that could raise the signal during a
  /// wait, and no real-time clock to measure `max`, so a wait that honoured the contract would
  /// never end. It is enough here only because `run_no_std_demo` drives the system with
  /// `run_until_idle`, which delivers until nothing is left instead of sleeping on the signal. A
  /// port on real hardware should sleep until an interrupt or a hardware timer raises the signal,
  /// as `CondvarSignal` in `crates/fraktor-actor-adaptor-std/src/condvar/signal.rs` does with a
  /// condition variable.
  fn wait(&self, _max: Duration) -> bool {
    self.raised.swap(false, Ordering::AcqRel)
  }
}
