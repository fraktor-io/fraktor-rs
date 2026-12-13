use std::sync::{Arc, Mutex};

pub type Vec<T> = Arc<T>;
pub type Slot<T, U = Vec<T>> = (Arc<T>, U);

pub struct Shadowed<T: Clone> {
  value: Mutex<Slot<T>>,
}

impl<T: Clone> Shadowed<T> {
  pub fn count(&self) -> usize {
    let copy = self.value.lock().unwrap().clone();
    Arc::strong_count(&copy.0)
  }
}
