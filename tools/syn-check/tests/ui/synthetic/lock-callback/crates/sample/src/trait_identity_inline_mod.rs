use std::{fmt as api, sync::Mutex};

pub fn with_inline_mod() {
  mod local {
    use std::sync::Mutex;

    mod defs {
      pub trait Callback: Fn() {}
    }

    use self::defs::Callback;

    pub struct Holder<T: Callback> {
      held: Mutex<Option<T>>,
    }

    impl<T: Callback> Holder<T> {
      pub fn set(&self, h: T) {
        *self.held.lock().unwrap() = Some(h);
      }
    }
  }
}

pub fn with_shadowing_inline_mod() {
  mod api {
    use std::sync::Mutex;

    pub trait Callback: Fn() {}
    use self::Callback as Debug;

    pub struct InnerHolder<T: Debug> {
      held: Mutex<Option<T>>,
    }

    impl<T: Debug> InnerHolder<T> {
      pub fn set(&self, h: T) {
        *self.held.lock().unwrap() = Some(h);
      }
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
