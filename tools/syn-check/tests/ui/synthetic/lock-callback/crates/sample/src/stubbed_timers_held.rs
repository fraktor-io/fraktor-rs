// #3928: `StubbedTimerScheduler` looked the keys of the user up while it held the lock of its timers: in the list
// that it had, and in a map.
use std::{
  collections::{HashMap, HashSet},
  mem,
  sync::{Arc, Mutex, PoisonError},
};

use fraktor_actor_typed_kernel::timer::{TimerKey, TimerMode};

type Entry = (TimerKey, TimerMode);
type Keyed<V> = HashMap<TimerKey, V>;

pub struct StubbedTimerScheduler {
  active_timers: Arc<Mutex<Vec<Entry>>>,
  modes: Mutex<HashMap<TimerKey, TimerMode>>,
  aliased: Mutex<Keyed<u32>>,
  cancelled: Mutex<HashSet<TimerKey>>,
  wrapped: Mutex<Option<Box<HashMap<TimerKey, u32>>>>,
}

impl StubbedTimerScheduler {
  pub fn start_timer(&self, key: TimerKey, mode: TimerMode) -> Option<Entry> {
    let mut guard = self.active_timers.lock().unwrap_or_else(PoisonError::into_inner);
    match guard.iter().position(|(active, ..)| *active == key) { // reported
      | Some(index) => Some(mem::replace(&mut guard[index], (key, mode))),
      | None => None,
    }
  }

  pub fn is_timer_active(&self, key: &TimerKey) -> bool {
    let guard = self.active_timers.lock().unwrap_or_else(PoisonError::into_inner);
    guard.iter().any(|(active, ..)| active == key) // reported
  }

  pub fn start_in_map(&self, key: &TimerKey, mode: TimerMode) -> Option<TimerMode> {
    let mut modes = self.modes.lock().unwrap();
    modes.insert(key.clone(), mode) // reported
  }

  pub fn is_in_map(&self, key: &TimerKey) -> bool {
    self.modes.lock().unwrap().contains_key(key) // reported
  }

  pub fn first_of(&self, entries: &[Entry]) -> Option<TimerMode> {
    let first = entries.first()?;
    self.modes.lock().unwrap().get(&first.0).copied() // reported
  }

  pub fn first_of_alias(&self, entries: &[Entry]) -> Option<u32> {
    let first = entries.first()?;
    self.aliased.lock().unwrap().get(&first.0).copied() // reported
  }

  pub fn is_first_cancelled(&self, entries: &[Entry]) -> Option<bool> {
    let first = entries.first()?;
    Some(self.cancelled.lock().unwrap().contains(&first.0)) // reported
  }

  pub fn first_of_wrapped(&self, entries: &[Entry]) -> Option<u32> {
    let first = entries.first()?;
    self.wrapped.lock().unwrap().as_mut()?.remove(&first.0) // reported
  }

  pub fn keep_single(&self) {
    self.cancelled.lock().unwrap().retain(|key| key.is_single()); // reported
  }
}
