// T の実装を呼ぶかどうかは、境界つきの型引数で型を書いた引数か、その型を返す関数かで見る。
use alloc::{string::String, sync::Arc, vec::Vec};

use spin::Mutex;

pub struct Table<K, V> {
  entries: Mutex<Vec<(K, V)>>,
  names: Mutex<Vec<String>>,
  handle: Mutex<Arc<u32>>,
}

impl<K: Ord + Clone, V: Clone> Table<K, V> {
  pub fn has_key(&self, key: &K) -> bool {
    self.entries.lock().iter().any(|(stored, _)| stored == key)
  }

  pub fn position(&self, key: &K) -> Result<usize, usize> {
    let entries = self.entries.lock();
    entries.binary_search_by(|(stored, _)| stored.cmp(key))
  }

  pub fn values(&self) -> Vec<V> {
    self.entries.lock().iter().map(|(_, value)| value.clone()).collect()
  }

  pub fn has_name(&self, name: &str) -> bool {
    self.names.lock().iter().any(|stored| stored == name)
  }

  pub fn handle(&self) -> Arc<u32> {
    self.handle.lock().clone()
  }
}
