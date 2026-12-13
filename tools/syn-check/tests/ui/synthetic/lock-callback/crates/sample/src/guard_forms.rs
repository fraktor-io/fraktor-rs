// ガードを束ねる形の幅：ブロック・if・match が返すガード、借用で延びる一時のガード、
// unwrap_or、代入で取り直すガード、名前を隠したあとの drop、閉包の引数の参照。
use std::sync::{Mutex, MutexGuard};

pub struct Shared {
  state: Mutex<u32>,
  other: Mutex<u32>,
}

impl Shared {
  pub fn from_block(&self, f: impl Fn()) {
    let _guard = { self.state.lock().unwrap() };
    f();
  }

  pub fn from_if(&self, f: impl Fn(), first: bool) {
    let _guard = if first { self.state.lock().unwrap() } else { self.other.lock().unwrap() };
    f();
  }

  pub fn borrowed(&self, f: impl Fn(u32)) {
    let value = &*self.state.lock().unwrap();
    f(*value);
  }

  pub fn unwrap_or(&self, f: impl Fn(), fallback: MutexGuard<'_, u32>) {
    let _guard = self.state.try_lock().unwrap_or(fallback);
    f();
  }

  pub fn relocked(&self, f: impl Fn()) {
    let mut guard = self.state.lock().unwrap();
    drop(guard);
    guard = self.state.lock().unwrap();
    f();
    drop(guard);
  }

  pub fn shadowed_guard(&self, f: impl Fn()) {
    let guard = self.state.lock().unwrap();
    let guard = self.other.lock().unwrap();
    drop(guard);
    f();
  }

  pub fn shadowed_by_value(&self, f: impl Fn()) {
    let guard = self.state.lock().unwrap();
    let guard = ();
    drop(guard);
    f();
  }

  pub fn literal_shadows_param(&self, f: impl Fn()) {
    let _guard = self.state.lock().unwrap();
    {
      let f = || {};
      f();
    }
    f();
  }

  pub fn by_mut_reference<F>(&self, f: &mut F)
  where
    F: FnMut(&u32),
  {
    let values = vec![*self.state.lock().unwrap()];
    let _guard = self.other.lock().unwrap();
    values.iter().for_each(f);
  }

  pub fn released_block(&self, f: impl Fn()) {
    let value = { *self.state.lock().unwrap() };
    f();
    let _ = value;
  }

  pub fn wildcard_pattern(&self, f: impl Fn()) {
    let Ok(_) = self.state.lock() else {
      return;
    };
    f();
  }

  pub fn closure_assigns_guard(&self, f: impl Fn()) {
    let mut result = Err(());
    let _acquire = || {
      result = self.state.lock();
    };
    f();
  }

  pub fn parenthesized_literal(&self) {
    let g = || {};
    let _guard = self.state.lock().unwrap();
    (g)();
  }

  pub fn borrowed_wildcard(&self, f: impl Fn()) {
    let _ = &*self.state.lock().unwrap();
    f();
  }

  pub fn relocked_in_inner_block(&self, f: impl Fn()) {
    let guard;
    {
      guard = self.state.lock().unwrap();
      drop(guard);
    }
    f();
  }

  pub fn reassigned_to_a_value(&self, f: impl Fn()) {
    let mut result = Err(());
    result = self.state.try_lock();
    result = Err(());
    f();
  }

  pub fn dropped_borrow(&self, f: impl Fn()) {
    let value = &*self.state.lock().unwrap();
    drop(value);
    f();
  }

  pub fn reassigned_through_or_else(&self, f: impl Fn()) {
    let mut result = self.state.try_lock();
    result = result.or_else(|_| self.other.try_lock());
    f();
  }

  pub fn closure_replaced_by_callback(&self, callback: fn()) {
    let mut g: fn() = || {};
    g = callback;
    let _guard = self.state.lock().unwrap();
    g();
  }

  pub fn err_holding_a_guard(&self, f: impl Fn()) {
    let mut result = self.state.lock();
    result = Err(self.other.lock().unwrap());
    f();
  }

  pub fn tuple_pattern_shadows_literal(&self, callback: fn()) {
    let g: fn() = || {};
    let (g,) = (callback,);
    let _guard = self.state.lock().unwrap();
    g();
  }

  pub fn borrow_assigned(&self, f: impl Fn()) {
    let mut value: &u32 = &0;
    value = &*self.state.lock().unwrap();
    f();
    let _ = value;
  }

  pub fn for_pattern_shadows_literal(&self, callbacks: Vec<fn()>) {
    let f: fn() = || {};
    let _guard = self.state.lock().unwrap();
    for f in callbacks {
      f();
    }
  }
}
