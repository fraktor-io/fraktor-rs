// Lookups of a generic key under a guard and in a `with` section: the key that is given decides, or the map.
use core::hash::Hash;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use spin::Mutex;

pub struct Registry<K, V> {
  entries: Mutex<HashMap<K, V>>,
  sorted: LockCell<BTreeMap<K, V>>,
  nested: Mutex<Nested<K>>,
  seen: Mutex<HashSet<K>>,
  ordered: LockCell<BTreeSet<K>>,
}

pub struct Nested<K> {
  lists: HashMap<K, Vec<u32>>,
}

impl<K: Hash + Eq + Ord, V> Registry<K, V> {
  pub fn guarded(&self, key: &K, owned: K, value: V) {
    let mut entries = self.entries.lock();
    let found = entries.get(key).is_some(); // reported
    let mutable = entries.get_mut(key).is_some(); // reported
    let pair = entries.get_key_value(key).is_some(); // reported
    let taken = entries.remove_entry(key); // reported
    let slot = entries.entry(owned); // reported
  }

  pub fn in_section(&self, key: &K, other: &K) -> bool {
    self.sorted.with(|sorted| {
      sorted.remove(key); // reported
      key == other // reported
    })
  }

  pub fn borrowed(&self, requests: &[Request<K>]) -> Option<u32> {
    let mut nested = self.nested.lock();
    let lists = &mut nested.lists;
    let list = lists.get_mut(&requests.first()?.wanted)?; // reported
    list.get(0).copied()
  }

  pub fn in_a_set(&self, requests: &[Request<K>]) -> Option<bool> {
    let first = requests.first()?;
    let seen = self.seen.lock();
    let known = seen.contains(&first.wanted); // reported
    Some(known || self.ordered.with(|ordered| ordered.contains(&first.wanted))) // reported
  }

  pub fn temporary(&self, key: &K) -> Option<V> {
    self.entries.lock().remove(key) // reported
  }
}

pub fn hashed_only<K: Hash>(table: &LockCell<Table>, key: K) {
  table.with(|table| table.insert(key, 1)); // reported
}
