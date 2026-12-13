mod closures {
  pub trait Callback: Fn() {}
}

mod plain {
  pub trait Callback {}
}

mod holder {
  use std::sync::Mutex;

  use super::closures::Callback as Handler;

  pub struct Holder<H: Handler> {
    held: Mutex<Option<H>>,
  }

  impl<H: Handler> Holder<H> {
    pub fn set(&self, h: H) {
      *self.held.lock().unwrap() = Some(h);
    }
  }

  pub fn shadowed() {
    use super::plain::Callback as Handler;

    struct Local<T: Handler> {
      held: Mutex<Option<T>>,
    }

    impl<T: Handler> Local<T> {
      fn set(&self, h: T) {
        *self.held.lock().unwrap() = Some(h);
      }
    }

    fn takes<T: Handler>(_: T) {}
  }
}
