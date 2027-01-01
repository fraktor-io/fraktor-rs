// The file `stage_timer_keys.rs` of the stream group, in another group: no `use` is followed, so the bare name counts.
use std::collections::BTreeMap;

use crate::kernel::async_time::TimerKey;

pub struct StageTimers {
  timers: LockCell<BTreeMap<TimerKey, u32>>,
}

impl StageTimers {
  pub fn cancel(&self, key: TimerKey) -> Option<u32> {
    self.timers.with(|timers| timers.remove(&key)) // reported
  }

  pub fn is_named(&self, key: &TimerKey) -> bool {
    self.timers.with(|timers| timers.keys().any(|active| active == key)) // reported
  }
}
