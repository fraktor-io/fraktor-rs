// A list, an array or a map of maps that are keyed by the user: a call on the outer container looks no such key up. A
// wrapper of one map hands the call on to it.
use std::{
  collections::{HashMap, VecDeque},
  sync::Mutex,
};

use crate::timer::TimerKey;

type Counts = HashMap<TimerKey, u32>;
type Tables = Vec<Counts>;
type Listed<T> = VecDeque<T>;

pub struct Tabled {
  listed: Mutex<Vec<HashMap<TimerKey, u32>>>,
  numbered: Mutex<HashMap<u32, HashMap<TimerKey, u32>>>,
  fixed: Mutex<[Counts; 2]>,
  paired: Mutex<Vec<(Counts, u32)>>,
  aliased: Mutex<Tables>,
  argued: LockCell<Listed<Counts>>,
  one: LockCell<Option<Counts>>,
}

impl Tabled {
  pub fn outer(&self, number: u32) {
    let first = self.listed.lock().unwrap().remove(0);
    let named = self.numbered.lock().unwrap().get(&0).is_some();
    let given = self.numbered.lock().unwrap().contains_key(&number);
    let second = self.fixed.lock().unwrap().get(1).is_some();
    let pair = self.paired.lock().unwrap().remove(0);
    let table = self.aliased.lock().unwrap().remove(0);
  }

  pub fn outer_in_a_section(&self, state: &LockCell<Tabled>) {
    state.with(|tabled| tabled.argued.remove(0));
  }

  pub fn wrapped(&self, state: &LockCell<Tabled>, wanted: &[Wanted]) -> Option<u32> {
    let first = wanted.first()?;
    state.with(|tabled| tabled.one.as_mut()?.remove(&first.id)) // reported
  }
}
