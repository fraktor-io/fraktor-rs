// PR #2458 の形：封筒に型を尋ねる関数は、利用者の `MessageEnvelope` の実装へ届く。
use core::any::TypeId;

use spin::Mutex;

pub struct Message;

impl Message {
  pub fn marker_type_id(&self) -> TypeId {
    TypeId::of::<Self>()
  }

  pub fn receive_timeout_type_id(&self) -> TypeId {
    TypeId::of::<Self>()
  }
}

pub struct Table {
  cell: LockCell<Vec<TypeId>>,
  spin: Mutex<Vec<TypeId>>,
}

impl Table {
  pub fn asked_in_section(&self, message: &Message) -> bool {
    self.cell.with(|table| table.contains(&message.marker_type_id()))
  }

  pub fn asked_under_guard(&self, message: &Message) -> bool {
    self.spin.lock().contains(&message.receive_timeout_type_id())
  }

  pub fn asked_before_section(&self, message: &Message) -> bool {
    let marker = message.marker_type_id();
    self.cell.with(|table| table.contains(&marker))
  }

  pub fn asked_before_guard(&self, message: &Message) -> bool {
    let marker = message.receive_timeout_type_id();
    self.spin.lock().contains(&marker)
  }
}
