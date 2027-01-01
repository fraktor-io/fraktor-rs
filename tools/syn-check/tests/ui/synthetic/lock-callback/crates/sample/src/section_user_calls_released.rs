// #1745 and #1229, fixed: the section only moves values out of the cell, and the code of the user runs behind it.
use alloc::sync::Arc;
use core::task::Waker;

pub struct Shared<T> {
  waker: LockCell<Option<Waker>>,
  values: LockCell<Arc<Vec<T>>>,
}

impl<T: Clone + PartialOrd> Shared<T> {
  pub fn complete(&self) {
    let waker = self.waker.with(|slot| slot.take());
    if let Some(waker) = waker {
      waker.wake();
    }
  }

  pub fn first(&self) -> Option<T> {
    self.values.with(|values| Arc::clone(values)).first().cloned()
  }

  pub fn holds(&self, value: &T) -> bool {
    self.values.with(|values| Arc::clone(values)).contains(value)
  }

  pub fn is_above(&self, value: &T) -> bool {
    let values = self.values.with(|values| Arc::clone(values));
    values.iter().all(|other| other < value)
  }
}
