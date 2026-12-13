use std::{collections::VecDeque, sync::Mutex};

mod plain {
  pub trait Callback {}
}

mod opaque {
  pub trait Message {}
}

mod closures {
  pub trait Callback: Fn() {}
}

mod cloned {
  pub trait Message: Clone {}
}

pub struct PlainHolder<C: plain::Callback> {
  plain: Mutex<Option<C>>,
}

impl<C: plain::Callback> PlainHolder<C> {
  pub fn set(&self, c: C) {
    *self.plain.lock().unwrap() = Some(c);
  }
}

pub struct ClosureHolder<C: closures::Callback> {
  closure: Mutex<Option<C>>,
}

impl<C: closures::Callback> ClosureHolder<C> {
  pub fn set(&self, c: C) {
    *self.closure.lock().unwrap() = Some(c);
  }
}

mod imported {
  use std::sync::Mutex;

  use super::closures::Callback as Handler;

  pub struct Imported<H: Handler> {
    imported: Mutex<Option<H>>,
  }

  impl<H: Handler> Imported<H> {
    pub fn set(&self, h: H) {
      *self.imported.lock().unwrap() = Some(h);
    }
  }
}

pub struct OpaqueQueue<M: opaque::Message> {
  opaque: Mutex<VecDeque<M>>,
}

impl<M: opaque::Message> OpaqueQueue<M> {
  pub fn has_head(&self) -> bool {
    self.opaque.lock().unwrap().front().cloned().is_some()
  }
}

pub struct ClonedQueue<M: cloned::Message> {
  cloned: Mutex<VecDeque<M>>,
}

impl<M: cloned::Message> ClonedQueue<M> {
  pub fn has_head(&self) -> bool {
    self.cloned.lock().unwrap().front().cloned().is_some()
  }
}
