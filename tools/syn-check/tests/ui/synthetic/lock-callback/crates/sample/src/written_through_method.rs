use std::{
  collections::BTreeMap,
  sync::{Arc, Mutex},
};

pub trait EventSink {}

pub struct ViaMethod {
  sink: Mutex<Option<Arc<dyn EventSink>>>,
  sinks: Mutex<BTreeMap<u32, Arc<dyn EventSink>>>,
  count: Mutex<Option<u32>>,
}

impl ViaMethod {
  pub fn set(&self, s: Arc<dyn EventSink>) {
    let mut slot = self.sink.lock().unwrap();
    *slot.as_mut().unwrap() = s;
  }

  pub fn set_try(&self, key: u32, s: Arc<dyn EventSink>) -> Option<()> {
    let mut slots = self.sinks.lock().unwrap();
    *slots.get_mut(&key)? = s;
    Some(())
  }

  pub fn set_count(&self, value: u32) {
    let mut slot = self.count.lock().unwrap();
    *slot.as_mut().unwrap() = value;
  }

  pub fn rebind(&self, other: &ViaMethod) {
    let mut slot = self.sink.lock().unwrap();
    slot = other.sink.lock().unwrap();
    drop(slot);
  }

  pub fn set_released(&self, s: Arc<dyn EventSink>) {
    let mut slot = self.sink.lock().unwrap();
    let old = slot.as_mut().map(|current| core::mem::replace(current, s));
    drop(slot);
    drop(old);
  }

  pub fn negate(&self, flag: &mut bool) {
    let slot = self.count.lock().unwrap();
    *flag = !slot.is_some();
  }

  pub fn set_reborrowed(&self, s: Arc<dyn EventSink>) {
    let mut slot = self.sink.lock().unwrap();
    let inner = slot.as_mut().unwrap();
    *inner = s;
  }

  pub fn set_entry(&self, key: u32, s: Arc<dyn EventSink>) {
    let mut slots = self.sinks.lock().unwrap();
    let entry = slots.entry(key).or_insert(Arc::clone(&s));
    *entry = s;
  }

  pub fn set_count_reborrowed(&self) {
    let mut slot = self.count.lock().unwrap();
    let inner = slot.as_mut().unwrap();
    *inner = 1;
  }

  pub fn count_sinks(&self) -> usize {
    let slots = self.sinks.lock().unwrap();
    let mut count = slots.len();
    count += 1;
    count
  }
}

pub struct Nested {
  state: Mutex<State>,
}

pub struct State {
  handler: Option<Arc<dyn EventSink>>,
  count: u32,
}

impl Nested {
  pub fn set(&self, s: Arc<dyn EventSink>) {
    let mut state = self.state.lock().unwrap();
    let handler = &mut state.handler;
    *handler = Some(s);
  }

  pub fn reset(&self) {
    let mut state = self.state.lock().unwrap();
    let count = &mut state.count;
    *count = 0;
  }
}
