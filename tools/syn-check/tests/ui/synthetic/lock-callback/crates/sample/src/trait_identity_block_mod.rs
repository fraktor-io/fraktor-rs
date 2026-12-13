use std::{fmt as api, sync::Mutex};

pub fn block_local_mod_bound() {
  mod local {
    pub trait Callback: Fn() {}
  }

  struct Holder<T: local::Callback> {
    held: Mutex<Option<T>>,
  }

  impl<T: local::Callback> Holder<T> {
    fn set(&self, h: T) {
      *self.held.lock().unwrap() = Some(h);
    }
  }
}

pub fn block_local_mod_struct_only_bound() {
  mod local {
    pub trait Callback: Fn() {}
  }

  struct StructBoundHolder<T: local::Callback> {
    held: Mutex<Option<T>>,
  }

  impl<T> StructBoundHolder<T> {
    fn set(&self, h: T) {
      *self.held.lock().unwrap() = Some(h);
    }
  }
}

pub fn block_local_mod_shadows_outer_import() {
  mod api {
    pub trait Debug: Fn() {}
  }

  struct InnerHolder<T: api::Debug> {
    held: Mutex<Option<T>>,
  }

  impl<T: api::Debug> InnerHolder<T> {
    fn set(&self, h: T) {
      *self.held.lock().unwrap() = Some(h);
    }
  }
}

pub struct OuterHolder<T: api::Debug> {
  held: Mutex<Option<T>>,
}

impl<T: api::Debug> OuterHolder<T> {
  pub fn set(&self, t: T) {
    *self.held.lock().unwrap() = Some(t);
  }
}
