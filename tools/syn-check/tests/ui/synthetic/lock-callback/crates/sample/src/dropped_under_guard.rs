// #868 の形：呼んだ側が持つ値を、ロックの区間の中で落とす。with の区間の中で引数の閉包を呼ぶ形と、
// 区間へ持ち込んで捨てる #1414/#1424 の形（register_held は違反、register_released は安全）。
use alloc::sync::Arc;

use spin::Mutex;

pub trait EventSink {}

pub struct LockCell<T>(Mutex<T>);

impl<T> LockCell<T> {
  pub fn with<R>(&self, _section: impl FnOnce(&mut T) -> R) -> R {
    todo!()
  }
}

pub struct Callbacks {
  closed: bool,
  queued: Vec<Box<dyn FnOnce() + Send>>,
}

impl Callbacks {
  fn register(&mut self, callback: Box<dyn FnOnce() + Send>) -> Result<(), Box<dyn FnOnce() + Send>> {
    if self.closed {
      return Err(callback);
    }
    self.queued.push(callback);
    Ok(())
  }
}

type SinkSlot = Option<Arc<dyn EventSink>>;

pub struct System {
  event_sink: Mutex<Option<Arc<dyn EventSink>>>,
  aliased_sink: Mutex<SinkSlot>,
  count: Mutex<u32>,
  inner: LockCell<Callbacks>,
  sink_cell: LockCell<Option<Arc<dyn EventSink>>>,
  count_cell: LockCell<u32>,
}

impl System {
  pub fn set_event_sink_held(&self, sink: Arc<dyn EventSink>) {
    *self.event_sink.lock() = Some(sink);
  }

  pub fn set_event_sink_released(&self, sink: Arc<dyn EventSink>) {
    let replaced = {
      let mut slot = self.event_sink.lock();
      slot.replace(sink)
    };
    drop(replaced);
  }

  pub fn set_event_sink_bound(&self, sink: Arc<dyn EventSink>) {
    let mut slot = self.event_sink.lock();
    *slot = Some(sink);
  }

  pub fn bump(&self) {
    *self.count.lock() = 1;
  }

  pub fn register_held<F>(&self, callback: F) -> bool
  where
    F: FnOnce() + Send + 'static,
  {
    self.inner.with(|s| s.register(Box::new(callback)).is_ok())
  }

  pub fn register_released<F>(&self, callback: F) -> bool
  where
    F: FnOnce() + Send + 'static,
  {
    let boxed: Box<dyn FnOnce() + Send> = Box::new(callback);
    let refused = self.inner.with(|s| s.register(boxed).err());
    let accepted = refused.is_none();
    drop(refused);
    accepted
  }

  pub fn count_held(&self, count: impl FnOnce(&Callbacks) -> usize) -> usize {
    self.inner.with(|s| count(s))
  }

  pub fn count_released(&self, count: impl FnOnce(usize) -> usize) -> usize {
    let queued = self.inner.with(|s| s.queued.len());
    count(queued)
  }

  pub fn set_sink_in_section(&self, sink: Arc<dyn EventSink>) {
    self.sink_cell.with(|slot| *slot = Some(sink));
  }

  pub fn set_sink_if_absent(&self, sink: Arc<dyn EventSink>) {
    self.sink_cell.with(|slot| {
      if slot.is_none() {
        *slot = Some(sink);
      }
    });
  }

  pub fn set_sink_released(&self, sink: Arc<dyn EventSink>) {
    let replaced = self.sink_cell.with(|slot| core::mem::replace(slot, Some(sink)));
    drop(replaced);
  }

  pub fn keep_first_sink(&self, sink: Arc<dyn EventSink>) {
    self.sink_cell.with(|slot| {
      slot.get_or_insert(sink);
    });
  }

  pub fn bump_in_section(&self) {
    self.count_cell.with(|count| *count = 1);
  }

  pub fn count_mapped(&self, count: impl FnOnce(&Callbacks) -> usize) -> Option<usize> {
    self.inner.with(|s| Some(&*s).map(count))
  }

  pub fn swap_guards(&self, other: &System) {
    let mut slot = self.event_sink.lock();
    slot = other.event_sink.lock();
    drop(slot);
  }

  pub fn relock_then_set(&self, sink: Arc<dyn EventSink>) {
    let mut slot = self.aliased_sink.lock();
    drop(slot);
    slot = self.event_sink.lock();
    *slot = Some(sink);
  }

  pub fn set_through_block_guard(&self, sink: Arc<dyn EventSink>) {
    let mut slot = { self.event_sink.lock() };
    *slot = Some(sink);
  }

  pub fn call_shadowed(&self, read: impl FnOnce() -> usize) -> usize {
    self.count_cell.with(|_| {
      let read = || 1;
      read()
    })
  }

  pub fn call_later(&self, callback: impl FnOnce() + Send) -> impl core::future::Future<Output = ()> {
    self.inner.with(|_| async move { callback() })
  }

  pub fn count_under_guard(&self, count: impl FnOnce(&Callbacks) -> usize) -> usize {
    let held = self.count.lock();
    let counted = self.inner.with(|s| count(s));
    drop(held);
    counted
  }

  pub fn set_through_chosen_guard(&self, sink: Arc<dyn EventSink>, first: bool) {
    let mut slot = (if first { self.event_sink.try_lock() } else { self.aliased_sink.try_lock() }).unwrap();
    *slot = Some(sink);
  }
}
