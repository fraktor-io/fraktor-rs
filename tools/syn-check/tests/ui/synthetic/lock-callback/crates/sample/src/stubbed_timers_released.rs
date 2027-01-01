// #3928, fixed: a call reads the map under the lock, looks the key up behind it, and writes a new map back.
use std::{
  collections::HashMap,
  mem,
  sync::{Arc, Mutex, PoisonError},
};

use fraktor_actor_typed_kernel::timer::{TimerKey, TimerMode};

pub struct StubbedTimerScheduler {
  active_timers: Mutex<Arc<HashMap<TimerKey, TimerMode>>>,
}

impl StubbedTimerScheduler {
  pub fn start_timer(&self, key: TimerKey, mode: TimerMode) {
    let mut timers = HashMap::clone(&self.snapshot());
    timers.insert(key, mode);
    drop(self.replace(timers));
  }

  pub fn is_timer_active(&self, key: &TimerKey) -> bool {
    self.snapshot().contains_key(key)
  }

  fn snapshot(&self) -> Arc<HashMap<TimerKey, TimerMode>> {
    self.active_timers.lock().unwrap_or_else(PoisonError::into_inner).clone()
  }

  fn replace(&self, timers: HashMap<TimerKey, TimerMode>) -> Arc<HashMap<TimerKey, TimerMode>> {
    mem::replace(&mut *self.active_timers.lock().unwrap_or_else(PoisonError::into_inner), Arc::new(timers))
  }
}
