// PR #1258 の StashBuffer（f2de9eb）のうち、ロックを持ったまま T の実装を呼ぶ 3 つの形。
use alloc::{collections::VecDeque, sync::Arc, vec::Vec};

use spin::{Mutex, MutexGuard};

struct StashState<T> {
  messages: VecDeque<T>,
}

pub struct StashBuffer<T: 'static> {
  state: Arc<Mutex<StashState<T>>>,
}

impl<T: 'static> StashBuffer<T> {
  pub fn contains(&self, message: &T) -> bool
  where
    T: PartialEq,
  {
    self.lock().messages.contains(message)
  }

  pub fn head(&self) -> Option<T>
  where
    T: Clone,
  {
    self.lock().messages.front().cloned()
  }

  fn snapshot(&self) -> Vec<T>
  where
    T: Clone,
  {
    self.lock().messages.iter().cloned().collect()
  }

  pub fn size(&self) -> usize {
    self.lock().messages.len()
  }

  fn lock(&self) -> MutexGuard<'_, StashState<T>> {
    self.state.lock()
  }
}
