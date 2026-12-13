// stash_buffer_held.rs と同じ 3 つを、ガードを落としてから T の実装を呼ぶ形に直したもの。
// メッセージを Arc で持ち、ロックの中では Arc を写すだけにする。
use alloc::{collections::VecDeque, sync::Arc, vec::Vec};

use spin::{Mutex, MutexGuard};

struct StashState<T> {
  messages: VecDeque<Arc<T>>,
}

pub struct StashBuffer<T: 'static> {
  state: Arc<Mutex<StashState<T>>>,
}

impl<T: 'static> StashBuffer<T> {
  pub fn contains(&self, message: &T) -> bool
  where
    T: PartialEq,
  {
    let messages: Vec<Arc<T>> = self.lock().messages.iter().map(Arc::clone).collect();
    messages.iter().any(|stashed| **stashed == *message)
  }

  pub fn head(&self) -> Option<T>
  where
    T: Clone,
  {
    let head = self.lock().messages.front().map(Arc::clone);
    head.map(|message| (*message).clone())
  }

  fn snapshot(&self) -> Vec<T>
  where
    T: Clone,
  {
    let state = self.lock();
    let messages: Vec<Arc<T>> = state.messages.iter().map(Arc::clone).collect();
    drop(state);
    messages.iter().map(|message| (**message).clone()).collect()
  }

  fn lock(&self) -> MutexGuard<'_, StashState<T>> {
    self.state.lock()
  }
}
