mod std {
  pub mod fmt {
    pub trait Debug: Fn() {}
  }
}

use ::std::fmt::Debug as Handler;

pub struct ViaUse<H: Handler> {
  held: ::std::sync::Mutex<Option<H>>,
}

impl<H: Handler> ViaUse<H> {
  pub fn set(&self, h: H) {
    *self.held.lock().unwrap() = Some(h);
  }
}

pub struct ViaPath<H: ::std::fmt::Debug> {
  held: ::std::sync::Mutex<Option<H>>,
}

impl<H: ::std::fmt::Debug> ViaPath<H> {
  pub fn set(&self, h: H) {
    *self.held.lock().unwrap() = Some(h);
  }
}

pub struct LocalRelative<H: std::fmt::Debug> {
  held: ::std::sync::Mutex<Option<H>>,
}

impl<H: std::fmt::Debug> LocalRelative<H> {
  pub fn set(&self, h: H) {
    *self.held.lock().unwrap() = Some(h);
  }
}
