// Nothing here looks a key of the user up under a lock: plain keys, positions in a list, a value of the user under a
// plain key, other types named `TimerKey` whose path is written with their module, a value that is read out of a map, and lookups behind the lock.
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use fraktor_stream_kernel::kernel::async_time;
use spin::Mutex;

pub struct Plain<K, V> {
  by_name: Mutex<HashMap<String, V>>,
  by_stage_key: LockCell<BTreeMap<async_time::TimerKey, u32>>,
  by_remote_key: LockCell<BTreeMap<fraktor_remote_port::TimerKey, u32>>,
  keys: Mutex<Vec<K>>,
  indices: Mutex<HashSet<usize>>,
  sorted_indices: LockCell<BTreeSet<usize>>,
  listed: Mutex<Vec<usize>>,
  nested: Mutex<HashMap<K, Vec<u32>>>,
}

impl<K: Eq + core::hash::Hash, V: PartialEq> Plain<K, V> {
  pub fn named(&self, name: &str, index: usize) -> bool {
    let removed = self.keys.lock().remove(index);
    self.by_name.lock().contains_key(name)
  }

  pub fn of_the_stage(&self, key: async_time::TimerKey, remote: fraktor_remote_port::TimerKey) {
    self.by_stage_key.with(|keys| keys.remove(&key));
    self.by_remote_key.with(|keys| keys.remove(&remote));
  }

  pub fn is_listed(&self, index: usize, slice: &[usize]) -> bool {
    self.indices.lock().contains(&index)
      || self.sorted_indices.with(|indices| indices.contains(&index) || slice.contains(&index))
      || self.listed.lock().contains(&index)
  }

  pub fn inserted_at(&self, index: usize, key: K) {
    self.keys.lock().insert(index, key);
  }

  pub fn first_number(&self) -> Option<u32> {
    self.nested.lock().values().next().unwrap().get(0).copied()
  }

  pub fn behind_the_lock(&self, key: &K) -> bool {
    let nested = self.nested.lock().clone_shared();
    nested.contains_key(key)
  }
}
