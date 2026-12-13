use std::sync::{Arc, Mutex};

pub trait EventSink {}

pub type Inner = u32;

mod sinks {
  use std::sync::Arc;

  pub type Inner = Arc<dyn super::EventSink>;
  pub type Wrapped = Inner;
  pub type Slot<T> = Option<T>;
}

mod vec_alias {
  pub type Items<T> = Vec<T>;
}

mod arc_alias {
  use std::sync::Arc;

  pub type Items<T> = Arc<T>;
}

mod fn_holder {
  use std::sync::Mutex;

  pub struct Boxed<T: Fn()> {
    slot: Mutex<Option<T>>,
  }

  impl<T: Fn()> Boxed<T> {
    pub fn set(&self, f: T) {
      *self.slot.lock().unwrap() = Some(f);
    }
  }
}

mod plain_holder {
  use std::sync::Mutex;

  pub struct Boxed<T> {
    slot: Mutex<Option<T>>,
  }

  impl<T> Boxed<T> {
    pub fn set(&self, v: T) {
      *self.slot.lock().unwrap() = Some(v);
    }
  }
}

mod with_sink {
  use std::sync::{Arc, Mutex};

  pub struct Holder {
    pub(super) slot: Mutex<Option<Arc<dyn super::EventSink>>>,
  }
}

mod with_count {
  use std::sync::Mutex;

  pub struct Holder {
    pub(super) slot: Mutex<u32>,
  }
}

impl with_sink::Holder {
  pub fn set_qualified(&self, sink: Arc<dyn EventSink>) {
    *self.slot.lock().unwrap() = Some(sink);
  }
}

impl with_count::Holder {
  pub fn reset_qualified(&self) {
    *self.slot.lock().unwrap() = 0;
  }
}

pub struct NestedAlias {
  slot: Mutex<sinks::Slot<sinks::Wrapped>>,
}

impl NestedAlias {
  pub fn set(&self, sink: sinks::Wrapped) {
    *self.slot.lock().unwrap() = Some(sink);
  }
}

mod renamed_use {
  use std::sync::Mutex;

  use super::sinks::{self, Wrapped as SinkAlias};

  pub struct Renamed {
    slot: Mutex<sinks::Slot<SinkAlias>>,
  }

  impl Renamed {
    pub fn set(&self, sink: SinkAlias) {
      *self.slot.lock().unwrap() = Some(sink);
    }
  }
}

mod cloned_bad {
  use std::sync::Mutex;

  use super::vec_alias::Items;

  pub struct Queue<T: Clone> {
    items: Mutex<Items<T>>,
  }

  impl<T: Clone> Queue<T> {
    pub fn snapshot(&self) -> Vec<T> {
      self.items.lock().unwrap().clone()
    }
  }
}

mod cloned_ok {
  use std::sync::Mutex;

  use super::arc_alias::Items;

  pub struct Queue<T: Clone> {
    items: Mutex<Items<T>>,
  }

  impl<T: Clone> Queue<T> {
    pub fn snapshot(&self) -> Items<T> {
      self.items.lock().unwrap().clone()
    }
  }
}

pub fn clone_param_bad<T: Clone>(lock: &Mutex<u32>, items: &vec_alias::Items<T>) -> Vec<T> {
  let _guard = lock.lock().unwrap();
  items.clone()
}

pub fn clone_param_ok<T: Clone>(lock: &Mutex<u32>, items: &arc_alias::Items<T>) -> arc_alias::Items<T> {
  let _guard = lock.lock().unwrap();
  items.clone()
}

pub type Shared = Arc<dyn EventSink>;

pub struct ExternalPath {
  slot: Mutex<Option<::external::Shared>>,
}

impl ExternalPath {
  pub fn clear(&self) {
    *self.slot.lock().unwrap() = None;
  }
}

pub fn block_shadow_ok(lock: &Mutex<u32>) {
  use arc_alias::Items;

  fn helper<T: Clone>(lock: &Mutex<u32>, items: &Items<T>) -> Items<T> {
    let _guard = lock.lock().unwrap();
    items.clone()
  }
  let _ = lock;
  let _ = helper::<u32>;
}

pub fn block_local_alias_bad(sink: Arc<dyn EventSink>) {
  type LocalShared = Arc<dyn EventSink>;

  struct LocalHolder {
    slot: Mutex<Option<LocalShared>>,
  }

  impl LocalHolder {
    fn set(&self, next: LocalShared) {
      *self.slot.lock().unwrap() = Some(next);
    }
  }

  let holder = LocalHolder { slot: Mutex::new(None) };
  holder.set(sink);
}

pub fn block_local_alias_ok() {
  type LocalShared = u32;

  struct LocalHolder {
    slot: Mutex<Option<LocalShared>>,
  }

  impl LocalHolder {
    fn set(&self, next: LocalShared) {
      *self.slot.lock().unwrap() = Some(next);
    }
  }

  let holder = LocalHolder { slot: Mutex::new(None) };
  holder.set(1);
}

pub fn block_local_alias_shadows_outer_ok() {
  type Shared = u32;

  struct ShadowHolder {
    slot: Mutex<Option<Shared>>,
  }

  impl ShadowHolder {
    fn set(&self, next: Shared) {
      *self.slot.lock().unwrap() = Some(next);
    }
  }

  let holder = ShadowHolder { slot: Mutex::new(None) };
  holder.set(1);
}

#[allow(non_snake_case)]
mod T {
  use std::sync::Arc;

  pub type Item = Arc<dyn super::EventSink>;
}

pub trait HasItem {
  type Item;
}

pub struct AssocHolder<T: HasItem> {
  slot: Mutex<Option<T::Item>>,
}

impl<T: HasItem<Item = u32>> AssocHolder<T> {
  pub fn set(&self, next: u32) {
    *self.slot.lock().unwrap() = Some(next);
  }
}

mod data_shadow {
  use std::sync::Mutex;

  pub type Items<T> = Vec<T>;

  pub struct Queue<U> {
    pub items: Mutex<Items<U>>,
  }
}

impl<Items: Clone> data_shadow::Queue<Items> {
  pub fn snapshot(&self) -> Vec<Items> {
    self.items.lock().unwrap().clone()
  }
}

mod ns_a {
  use std::sync::Arc;

  pub type Shared = Arc<dyn super::EventSink>;
}

mod ns_order_type_first {
  use std::sync::Mutex;

  mod c {
    pub fn a() {}
  }

  use super::ns_a as a;
  use self::c::a;

  pub struct Holder {
    slot: Mutex<Option<a::Shared>>,
  }

  impl Holder {
    pub fn set(&self, next: a::Shared) {
      a();
      *self.slot.lock().unwrap() = Some(next);
    }
  }
}

mod ns_order_value_first {
  use std::sync::Mutex;

  mod c {
    pub fn a() {}
  }

  use self::c::a;
  use super::ns_a as a;

  pub struct Holder {
    slot: Mutex<Option<a::Shared>>,
  }

  impl Holder {
    pub fn set(&self, next: a::Shared) {
      a();
      *self.slot.lock().unwrap() = Some(next);
    }
  }
}
