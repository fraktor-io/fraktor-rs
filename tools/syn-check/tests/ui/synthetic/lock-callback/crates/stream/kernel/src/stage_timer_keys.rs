// The `TimerKey` of a stream stage is a number. The crate group of the file tells, not the `use`.
use std::collections::BTreeMap;

use crate::kernel::async_time::TimerKey;

pub struct StageTimers {
  timers: LockCell<BTreeMap<TimerKey, u32>>,
}

impl StageTimers {
  pub fn cancel(&self, key: TimerKey) -> Option<u32> {
    self.timers.with(|timers| timers.remove(&key))
  }

  pub fn is_named(&self, key: &TimerKey) -> bool {
    self.timers.with(|timers| timers.keys().any(|active| active == key))
  }
}
