// #3916, fixed: the lock guards the variable alone, and the keys are compared on the map that was read.
use alloc::{sync::Arc, vec::Vec};
use core::mem;

use spin::Mutex;

use crate::timer::TimerKey;

struct ActorTimer {
  key: TimerKey,
  generation: u64,
}

pub struct ActorTimers {
  timers: Mutex<(u64, Arc<Vec<ActorTimer>>)>,
}

impl ActorTimers {
  pub fn start_timer(&self, key: TimerKey, started: ActorTimer) {
    let timers = self.timers();
    let replaced = timers.iter().position(|timer| timer.key == key);
    let last = mem::replace(&mut self.timers.lock().1, updated(&timers, replaced, started));
    drop(last);
  }

  pub fn is_timer_active(&self, key: &TimerKey) -> bool {
    self.timers().iter().any(|timer| timer.key == *key)
  }

  fn timers(&self) -> Arc<Vec<ActorTimer>> {
    self.timers.lock().1.clone()
  }
}
