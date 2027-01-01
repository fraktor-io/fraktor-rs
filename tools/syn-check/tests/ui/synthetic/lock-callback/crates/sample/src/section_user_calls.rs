// #1745 and #1229: a `with` section holds the lock as a guard does, so the same calls are reported in it.
use core::task::Waker;

pub struct Shared<T> {
  waker: LockCell<Option<Waker>>,
  values: LockCell<Vec<T>>,
}

impl<T: Clone + PartialOrd + Ord> Shared<T> {
  pub fn complete(&self) {
    self.waker.with(|slot| {
      if let Some(waker) = slot.take() {
        waker.wake(); // reported
      }
    });
  }

  pub fn notify(&self) {
    self.waker.with(|slot| slot.as_ref().map(|waker| waker.wake_by_ref())); // reported
  }

  pub fn first(&self) -> Option<T> {
    self.values.with(|values| values.first().cloned()) // reported
  }

  pub fn holds(&self, value: &T) -> bool {
    self.values.with(|values| values.contains(value)) // reported
  }

  pub fn is_above(&self, value: &T) -> bool {
    self.values.with(|values| values.iter().all(|other| other < value)) // reported
  }

  pub fn place_of(&self, value: &T) -> Result<usize, usize> {
    self.values.with(|values| values.binary_search(value)) // reported
  }
}
