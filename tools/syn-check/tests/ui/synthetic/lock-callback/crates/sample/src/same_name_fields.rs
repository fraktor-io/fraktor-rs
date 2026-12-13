use std::sync::{Arc, Mutex};

pub trait EventSink {}

pub struct Caught {
  sink: Mutex<Option<Arc<dyn EventSink>>>,
}

impl Caught {
  pub fn set(&self, s: Arc<dyn EventSink>) {
    *self.sink.lock().unwrap() = Some(s);
  }
}

pub struct Counter {
  sink: Mutex<u32>,
}

impl Counter {
  pub fn reset(&self) {
    *self.sink.lock().unwrap() = 0;
  }

  pub fn reset_bound(&self) {
    let mut slot = self.sink.lock().unwrap();
    *slot = 0;
  }
}

pub fn reset_any(counter: &Counter) {
  *counter.sink.lock().unwrap() = 0;
}
