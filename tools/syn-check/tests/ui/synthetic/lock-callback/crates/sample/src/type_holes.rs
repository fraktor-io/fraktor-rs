use std::sync::{Arc, Mutex};

pub trait EventSink {}

pub struct Renamed<F: Fn()> {
  action: Mutex<Option<F>>,
}

impl<G: Fn()> Renamed<G> {
  pub fn set(&self, g: G) {
    *self.action.lock().unwrap() = Some(g);
  }
}

pub struct Bounded<F>
where
  F: FnMut(),
{
  action: Mutex<Option<F>>,
}

impl<G: FnMut()> Bounded<G> {
  pub fn set(&self, g: G) {
    let mut slot = self.action.lock().unwrap();
    *slot = Some(g);
  }
}

pub struct ImplBound<F> {
  action: Mutex<Option<F>>,
}

impl<G: FnOnce()> ImplBound<G> {
  pub fn set(&self, g: G) {
    *self.action.lock().unwrap() = Some(g);
  }
}

pub struct Tuple(Mutex<Option<Arc<dyn EventSink>>>);

impl Tuple {
  pub fn set(&self, s: Arc<dyn EventSink>) {
    *self.0.lock().unwrap() = Some(s);
  }

  pub fn set_bound(&self, s: Arc<dyn EventSink>) {
    let mut slot = self.0.lock().unwrap();
    *slot = Some(s);
  }
}

pub type SharedSink = Arc<dyn EventSink>;

pub struct Aliased {
  shared: Mutex<Option<SharedSink>>,
}

impl Aliased {
  pub fn set(&self, s: SharedSink) {
    *self.shared.lock().unwrap() = Some(s);
  }
}

pub type Handler<T> = Box<dyn Fn(T) + Send>;
pub type Handlers = Vec<Handler<u32>>;

pub struct AliasOfAlias {
  handlers: Mutex<Handlers>,
}

impl AliasOfAlias {
  pub fn set(&self, handlers: Handlers) {
    *self.handlers.lock().unwrap() = handlers;
  }
}

pub trait Callback: Fn() {}
pub trait Nested: Callback + Send {}

pub struct Super<C: Callback> {
  callback: Mutex<Option<C>>,
}

impl<C: Callback> Super<C> {
  pub fn set(&self, c: C) {
    *self.callback.lock().unwrap() = Some(c);
  }
}

pub struct Deeper<N: Nested> {
  callback: Mutex<Option<N>>,
}

impl<N: Nested> Deeper<N> {
  pub fn set(&self, n: N) {
    *self.callback.lock().unwrap() = Some(n);
  }
}

pub struct Plain<T> {
  value: Mutex<Option<T>>,
}

impl<T: Clone> Plain<T> {
  pub fn set(&self, v: T) {
    *self.value.lock().unwrap() = Some(v);
  }
}

pub type Count = u32;
pub trait Named: Send {}

pub struct Owned<N: Named>(Mutex<Count>, Mutex<Option<N>>);

impl<N: Named> Owned<N> {
  pub fn set(&self, c: Count, n: N) {
    *self.0.lock().unwrap() = c;
    *self.1.lock().unwrap() = Some(n);
  }
}

pub fn set_pair(pair: &mut (u32, u32), lock: &Mutex<u32>) {
  let _guard = lock.lock().unwrap();
  pair.0 = 1;
}

impl Tuple {
  pub fn set_released(&self, s: Arc<dyn EventSink>) {
    let old = self.0.lock().unwrap().replace(s);
    drop(old);
  }
}

pub type Slot<T> = Option<T>;

pub struct Renamed2<F: Fn()> {
  action: Mutex<Slot<F>>,
}

impl<F: Fn()> Renamed2<F> {
  pub fn set(&self, f: F) {
    *self.action.lock().unwrap() = Some(f);
  }
}

pub struct Counted {
  counted: Mutex<Slot<u32>>,
}

impl Counted {
  pub fn set<T: Fn()>(&self, _callback: T) {
    *self.counted.lock().unwrap() = Some(1);
  }
}
