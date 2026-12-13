// main に入った StashBuffer（#1258 の直し）の形。ロックの中で写すのは Arc と、T を値で
// 持たない型（Behavior<T>）だけなので、T の Clone は走らない。
use alloc::{collections::VecDeque, sync::Arc};

use spin::{Mutex, MutexGuard};

pub struct Behavior<T> {
  inner: Arc<dyn Fn(&T)>,
}

struct StashState<T> {
  messages: VecDeque<Arc<T>>,
  unstashing: Option<Behavior<T>>,
}

pub struct StashBuffer<T: 'static> {
  state: Arc<Mutex<StashState<T>>>,
}

impl<T: Clone + 'static> StashBuffer<T> {
  pub fn head(&self) -> Option<T> {
    let head = self.lock().messages.front().cloned();
    head.map(|message| T::clone(&message))
  }

  pub fn current(&self) -> Option<Behavior<T>> {
    self.lock().unstashing.clone()
  }

  pub fn replace(&self, started: Behavior<T>) -> Option<Behavior<T>> {
    self.lock().unstashing.replace(started.clone())
  }

  fn lock(&self) -> MutexGuard<'_, StashState<T>> {
    self.state.lock()
  }
}
