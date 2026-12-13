// クロージャと関数の値を、ロックを持ったまま呼ぶ形と、呼ばない形。
use alloc::{boxed::Box, vec::Vec};
use std::sync::{Mutex, RwLock};

struct Registry {
  handlers: Vec<Box<dyn Fn(u32) + Send>>,
  on_change: Box<dyn Fn(u32) + Send>,
  value: u32,
}

pub struct Hub {
  registry: Mutex<Registry>,
  table: RwLock<Vec<u32>>,
}

impl Hub {
  pub fn notify_param(&self, f: impl Fn(u32)) {
    let registry = self.registry.lock().unwrap();
    f(registry.value);
  }

  pub fn notify_field(&self) {
    let registry = self.registry.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    (registry.on_change)(registry.value);
  }

  pub fn notify_each(&self, value: u32) {
    for handler in self.registry.lock().unwrap().handlers.iter() {
      handler(value);
    }
  }

  pub fn visit<F>(&self, mut visitor: F)
  where
    F: FnMut(&u32),
  {
    self.table.read().unwrap().iter().for_each(&mut visitor);
  }

  pub fn update(&self, change: &mut dyn FnMut(&mut Vec<u32>)) {
    change(&mut self.table.write().unwrap());
  }

  pub fn register(&self, handler: impl Fn(u32) + Send + 'static) {
    self.registry.lock().unwrap().handlers.push(Box::new(handler));
  }

  pub fn notify_released(&self, f: impl Fn(u32)) {
    let value = self.registry.lock().unwrap().value;
    f(value);
  }

  pub fn notify_after_drop(&self, f: impl Fn(u32)) {
    let registry = self.registry.lock().unwrap();
    let value = registry.value;
    drop(registry);
    f(value);
  }

  pub fn notify_after_condition(&self, f: impl Fn(u32)) {
    if self.registry.lock().unwrap().value > 0 {
      f(1);
    }
  }

  pub fn local_closure(&self) -> u32 {
    let double = |value: u32| value * 2;
    let registry = self.registry.lock().unwrap();
    double(registry.value)
  }
}
