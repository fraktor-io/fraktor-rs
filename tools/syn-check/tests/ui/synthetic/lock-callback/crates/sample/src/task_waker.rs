// #1229 の形：future の poll が読む mutex を持ったまま、その future の waker を起こす。
use core::task::Waker;

use spin::Mutex;

struct Shared {
  waker: Option<Waker>,
  done: bool,
}

pub struct Notifier {
  shared: Mutex<Shared>,
}

impl Notifier {
  pub fn complete_bound(&self) {
    let mut shared = self.shared.lock();
    shared.done = true;
    if let Some(waker) = shared.waker.take() {
      waker.wake();
    }
  }

  pub fn complete_scrutinee(&self) {
    if let Some(waker) = self.shared.lock().waker.take() {
      waker.wake();
    }
  }

  pub fn complete_by_ref(&self) {
    match self.shared.lock().waker.as_ref() {
      | Some(waker) => waker.wake_by_ref(),
      | None => {},
    }
  }

  pub fn complete_released(&self) {
    let mut shared = self.shared.lock();
    shared.done = true;
    let waker = shared.waker.take();
    drop(shared);
    if let Some(waker) = waker {
      waker.wake();
    }
  }

  pub fn complete_after_statement(&self) {
    let waker = self.shared.lock().waker.take();
    if let Some(waker) = waker {
      waker.wake();
    }
  }

  pub fn complete_in_block(&self) {
    let waker = {
      let mut shared = self.shared.lock();
      shared.done = true;
      shared.waker.take()
    };
    if let Some(waker) = waker {
      waker.wake();
    }
  }
}
