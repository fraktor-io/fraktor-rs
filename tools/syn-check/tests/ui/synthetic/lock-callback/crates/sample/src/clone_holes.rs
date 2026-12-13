use std::{
  collections::VecDeque,
  sync::{Arc, Mutex},
};

pub struct Queue<T: Clone> {
  queued: Mutex<VecDeque<T>>,
}

impl<U: Clone> Queue<U> {
  pub fn has_head(&self) -> bool {
    self.queued.lock().unwrap().front().cloned().is_some()
  }
}

pub struct Pair<T: Clone>(Mutex<VecDeque<T>>);

impl<T: Clone> Pair<T> {
  pub fn has_head(&self) -> bool {
    self.0.lock().unwrap().front().cloned().is_some()
  }
}

pub type Items<T> = VecDeque<T>;

pub struct Aliased<T: Clone> {
  aliased: Mutex<Items<T>>,
}

impl<T: Clone> Aliased<T> {
  pub fn has_head(&self) -> bool {
    self.aliased.lock().unwrap().front().cloned().is_some()
  }
}

pub trait Message: Clone {}

pub struct Inbox<M: Message> {
  inbox: Mutex<VecDeque<M>>,
}

impl<M: Message> Inbox<M> {
  pub fn has_head(&self) -> bool {
    self.inbox.lock().unwrap().front().cloned().is_some()
  }
}

pub struct Handles<T: Clone> {
  handles: Mutex<VecDeque<Arc<T>>>,
}

impl<T: Clone> Handles<T> {
  pub fn has_head(&self) -> bool {
    self.handles.lock().unwrap().front().cloned().is_some()
  }
}

pub struct Shared<T: Clone>(Mutex<VecDeque<Arc<T>>>);

impl<T: Clone> Shared<T> {
  pub fn has_head(&self) -> bool {
    self.0.lock().unwrap().front().cloned().is_some()
  }
}

pub struct Renamed<M: Clone> {
  renamed: Mutex<Items<M>>,
}

impl<M: Clone> Renamed<M> {
  pub fn has_head(&self) -> bool {
    self.renamed.lock().unwrap().front().cloned().is_some()
  }
}

pub struct Unrelated<U> {
  unrelated: Mutex<Items<Arc<U>>>,
}

impl<T: Clone, U> Unrelated<U> {
  pub fn has_head(&self, _seed: T) -> bool {
    self.unrelated.lock().unwrap().front().cloned().is_some()
  }
}

pub const N: usize = 2;

pub struct Fixed<const L: usize, T> {
  fixed: Mutex<VecDeque<T>>,
}

impl<U: Clone> Fixed<N, U> {
  pub fn has_head(&self) -> bool {
    self.fixed.lock().unwrap().front().cloned().is_some()
  }
}

pub struct FixedClosure<const L: usize, F> {
  action: Mutex<Option<F>>,
}

impl<G: Fn()> FixedClosure<N, G> {
  pub fn set(&self, g: G) {
    *self.action.lock().unwrap() = Some(g);
  }
}

pub type Listed<T, U = Vec<T>> = (Arc<T>, U);

pub struct Listing<T: Clone> {
  listing: Mutex<Listed<T>>,
}

impl<T: Clone> Listing<T> {
  pub fn count(&self) -> usize {
    let copy = self.listing.lock().unwrap().clone();
    copy.1.len()
  }
}
