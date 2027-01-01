// #3916: `ActorTimers` compared the keys of the user while it held the lock of its timers.
use alloc::vec::Vec;

use spin::Mutex;

use crate::timer::TimerKey;

struct ActorTimer {
  key: TimerKey,
  generation: u64,
}

pub struct ActorTimers {
  timers: Mutex<(u64, Vec<ActorTimer>)>,
}

impl ActorTimers {
  pub fn start_timer(&self, key: TimerKey) -> Option<ActorTimer> {
    let mut timers = self.timers.lock();
    timers.1.iter().position(|timer| timer.key == key).map(|index| timers.1.remove(index)) // reported
  }

  pub fn is_timer_active(&self, key: &TimerKey) -> bool {
    self.timers.lock().1.iter().any(|timer| timer.key == *key) // reported
  }

  pub fn generation_of(&self, message: &Message) -> Option<u64> {
    let timers = self.timers.lock();
    timers.1.iter().find(|timer| timer.key == *message.key()).map(|timer| timer.generation) // reported
  }
}
