// RawLock を実装する impl の lock と try_lock の本体だけは対象外。同じ impl のほかのメソッドと、
// ほかの trait や固有の impl の lock は対象のまま。
use spin::Mutex;

pub unsafe trait RawLock {
  fn lock(&self, section: &mut dyn FnMut());
  fn lock_twice(&self, section: &mut dyn FnMut());
  fn try_lock(&self, section: &mut dyn FnMut()) -> bool;
}

pub trait Section {
  fn lock(&self, section: &mut dyn FnMut());
}

struct SpinRawLock(Mutex<()>);

unsafe impl RawLock for SpinRawLock {
  fn lock(&self, section: &mut dyn FnMut()) {
    let _guard = self.0.lock();
    section();
  }

  fn lock_twice(&self, section: &mut dyn FnMut()) {
    let _guard = self.0.lock();
    section();
    section();
  }

  fn try_lock(&self, section: &mut dyn FnMut()) -> bool {
    let Some(_guard) = self.0.try_lock() else {
      return false;
    };
    section();
    true
  }
}

impl Section for SpinRawLock {
  fn lock(&self, section: &mut dyn FnMut()) {
    let _guard = self.0.lock();
    section();
  }
}

impl SpinRawLock {
  pub fn lock(&self, section: &mut dyn FnMut()) {
    let _guard = self.0.lock();
    section();
  }
}
