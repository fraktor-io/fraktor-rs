use std::sync::Mutex;

pub trait EventSink {}

pub type Pick<T = Cached, U = Box<dyn EventSink>> = (T, U);
pub type Cached = Pick<u32>;

pub struct Owner {
  second: Mutex<Cached>,
  first: Mutex<Pick>,
}

impl Owner {
  pub fn set_first(&self, value: Pick) {
    *self.first.lock().unwrap() = value;
  }

  pub fn set_second(&self, value: Cached) {
    *self.second.lock().unwrap() = value;
  }
}
