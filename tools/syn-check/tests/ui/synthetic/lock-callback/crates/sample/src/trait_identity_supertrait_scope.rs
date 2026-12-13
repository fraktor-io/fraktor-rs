use std::sync::Mutex;

mod closures {
  pub trait C: Fn() {}
}

mod plain {
  pub trait C {}
}

use self::{closures as api, plain as plain_api};

pub fn shadowed_by_local_mod() {
  mod api {
    pub trait C {}
  }

  trait Local: api::C {}

  struct Holder<T: Local> {
    held: Mutex<Option<T>>,
  }

  impl<T: Local> Holder<T> {
    fn set(&self, t: T) {
      *self.held.lock().unwrap() = Some(t);
    }
  }
}

pub fn shadowed_by_local_use() {
  use self::plain as api;

  trait LocalUse: api::C {}

  struct UseHolder<T: LocalUse> {
    held: Mutex<Option<T>>,
  }

  impl<T: LocalUse> UseHolder<T> {
    fn set(&self, t: T) {
      *self.held.lock().unwrap() = Some(t);
    }
  }
}

pub fn resolved_to_local_mod_closure() {
  mod plain_api {
    pub trait C: Fn() {}
  }

  trait LocalClosure: plain_api::C {}

  struct ClosureHolder<T: LocalClosure> {
    held: Mutex<Option<T>>,
  }

  impl<T: LocalClosure> ClosureHolder<T> {
    fn set(&self, t: T) {
      *self.held.lock().unwrap() = Some(t);
    }
  }
}
