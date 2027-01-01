// A name that is assigned another guard stands for the map behind that guard, and one that is assigned no guard for
// none. The key that is looked up is a local value, so the map alone decides.
use std::{
  collections::HashMap,
  sync::{Mutex, MutexGuard},
};

use crate::timer::TimerKey;

pub struct Timers {
  plain: Mutex<HashMap<u64, u32>>,
  keyed: Mutex<HashMap<TimerKey, u32>>,
}

impl Timers {
  pub fn from_plain_to_keyed(&self, wanted: &[Wanted]) -> Option<u32> {
    let first = wanted.first()?;
    let mut guard = self.plain.lock().unwrap();
    let before = guard.get(&first.id);
    guard = self.keyed.lock().unwrap();
    guard.get(&first.id).copied() // reported
  }

  pub fn from_keyed_to_plain(&self, wanted: &[Wanted]) -> Option<u32> {
    let first = wanted.first()?;
    let mut guard = self.keyed.lock().unwrap();
    let before = guard.get(&first.id); // reported
    guard = self.plain.lock().unwrap();
    guard.get(&first.id).copied()
  }

  pub fn through_another_name(&self, wanted: &[Wanted]) -> Option<u32> {
    let first = wanted.first()?;
    let mut guard = self.plain.lock().unwrap();
    let keyed = self.keyed.lock().unwrap();
    guard = keyed;
    guard.get(&first.id).copied() // reported
  }

  pub fn from_keyed_to_none(&self, wanted: &[Wanted], other: &Mutex<u32>) -> Option<u32> {
    let first = wanted.first()?;
    let mut slot = self.keyed.lock().unwrap();
    slot = None;
    let held = other.lock().unwrap();
    slot.get(&first.id).copied()
  }

  pub fn bound_later(&self, wanted: &[Wanted]) -> Option<u32> {
    let first = wanted.first()?;
    let guard: MutexGuard<'_, _>;
    guard = self.keyed.lock().unwrap();
    guard.get(&first.id).copied() // reported
  }
}
