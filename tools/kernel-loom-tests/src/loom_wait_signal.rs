// SPDX-License-Identifier: Apache-2.0

//! The port's wake signal on loom's condition variable.

use core::mem;
use core::time::Duration;

use fraktor_actor_port::WakeSignal;
use loom::sync::{Condvar, Mutex};

/// A signal whose raise before the wait is kept, and whose wait lowers it. A
/// wait ends only when the signal is raised, whatever its limit, so loom
/// reports a deadlock when nothing wakes a caller.
#[derive(Default)]
pub struct LoomWaitSignal {
  raised: Mutex<bool>,
  wakeup: Condvar,
}

impl WakeSignal for LoomWaitSignal {
  fn notify(&self) {
    let mut raised = self.raised.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    *raised = true;
    self.wakeup.notify_all();
  }

  fn wait(&self, _max: Duration) -> bool {
    let mut raised = self.raised.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    while !*raised {
      raised = self.wakeup.wait(raised).unwrap_or_else(|poisoned| poisoned.into_inner());
    }
    mem::replace(&mut *raised, false)
  }
}
