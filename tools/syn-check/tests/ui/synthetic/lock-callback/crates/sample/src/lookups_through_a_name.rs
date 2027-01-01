// A map that is reached through a local name: what the name was given is not followed (#1982), so the key in the call
// alone decides, whatever the name is assigned.
use std::{collections::HashMap, sync::Mutex};

use crate::timer::TimerKey;

pub struct Timers {
  plain: Mutex<HashMap<u64, u32>>,
  keyed: Mutex<HashMap<TimerKey, u32>>,
}

impl Timers {
  pub fn of_a_local_key(&self, wanted: &[Wanted]) -> Option<u32> {
    let first = wanted.first()?;
    let mut guard = self.keyed.lock().unwrap();
    let before = guard.get(&first.id);
    guard = self.plain.lock().unwrap();
    guard.get(&first.id).copied()
  }

  pub fn of_a_parameter(&self, key: &TimerKey) -> Option<u32> {
    let guard = self.keyed.lock().unwrap();
    guard.get(key).copied() // reported
  }

  pub fn of_a_parameter_after_an_assignment(&self, key: &TimerKey) -> Option<u32> {
    let mut guard = self.plain.lock().unwrap();
    guard = self.keyed.lock().unwrap();
    guard.get(key).copied() // reported
  }

  pub fn of_a_number(&self, number: u64) -> Option<u32> {
    let guard = self.plain.lock().unwrap();
    guard.get(&number).copied()
  }
}
