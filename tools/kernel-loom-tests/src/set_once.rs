// SPDX-License-Identifier: Apache-2.0

//! A slot that two threads set while a third one reads it (#2535).
//!
//! The slot is the kernel's own. loom sees its pointer ([`WATCHED`]), so it
//! tries every order of the two sets and the reads, and every pointer that the
//! memory orders in the source let a read return. It also sees the value
//! behind the pointer. A thread that reads or drops a value whose making
//! nothing orders before is reported as a causality violation.

use alloc::boxed::Box;
use alloc::vec::Vec;
use core::sync::atomic::{AtomicU32, Ordering};

use loom::cell::UnsafeCell;
use loom::thread;

use crate::kernel::sync::{Arc, SetOnce};

/// The files whose atomics loom sees in this model.
pub const WATCHED: &[&str] = &["sync/set_once.rs"];

/// The setter that wins puts its value there for good, and the other one gets
/// its own back. Whoever finds a value finds the whole of it, and keeps
/// finding it. Each value is dropped once: the lost one by its setter, and the
/// other one with the slot.
pub fn two_setters_meet_a_reader() {
  let drops: Arc<[AtomicU32; 2]> = Arc::default();
  let slot = Arc::new(SetOnce::new());
  assert!(slot.get().is_none(), "nobody has set the slot");
  let setters = [1, 2].map(|number| {
    let (slot, drops) = (Arc::clone(&slot), Arc::clone(&drops));
    thread::spawn(move || {
      let won = match slot.set(Box::new(Made::new(number, drops))) {
        | Ok(kept) => {
          assert_eq!(kept.number(), number, "the winner is lent its own value");
          true
        },
        | Err(handed_back) => {
          assert_eq!(handed_back.number(), number, "the other setter gets its own value back");
          false
        },
      };
      let found = slot.get().map(Made::number).expect("a set slot has a value");
      (number, won, found)
    })
  });
  let reader = {
    let slot = Arc::clone(&slot);
    thread::spawn(move || [slot.get(), slot.get()].map(|found| found.map(Made::number)))
  };

  let [first, second] = reader.join().expect("the reader");
  let outcomes = setters.map(|setter| setter.join().expect("a setter"));
  let kept = slot.get().map(Made::number).expect("the slot is set");
  let winners: Vec<u32> = outcomes.iter().filter(|(_, won, _)| *won).map(|(number, ..)| *number).collect();
  assert_eq!(winners, [kept], "one setter wins, and its value stays");
  assert!(outcomes.iter().all(|(.., found)| *found == kept), "both setters find it: {outcomes:?}");
  assert!(first.is_none_or(|found| found == kept && second == first), "the reader keeps it: {first:?}, {second:?}");
  assert!(second.is_none_or(|found| found == kept), "the reader finds no other value: {second:?}");

  let dropped = |number: u32| drops[number as usize - 1].load(Ordering::Relaxed);
  assert_eq!((dropped(kept), dropped(3 - kept)), (0, 1), "only the lost value is dropped yet");
  drop(slot);
  assert_eq!((dropped(1), dropped(2)), (1, 1), "each value is dropped once");
}

/// A value whose number loom watches, and that counts its drops.
struct Made {
  number: UnsafeCell<u32>,
  drops: Arc<[AtomicU32; 2]>,
}

// SAFETY: the number is written once, before the value is shared, and loom
// checks that every read comes after that.
unsafe impl Send for Made {}
// SAFETY: as above.
unsafe impl Sync for Made {}

impl Made {
  fn new(number: u32, drops: Arc<[AtomicU32; 2]>) -> Self {
    Self { number: UnsafeCell::new(number), drops }
  }

  fn number(&self) -> u32 {
    // SAFETY: nobody writes the number once the value is shared.
    self.number.with(|number| unsafe { *number })
  }
}

impl Drop for Made {
  fn drop(&mut self) {
    // loom reports this access when a read of the number is not ordered
    // before it.
    // SAFETY: nobody else has the value any more.
    let number = self.number.with_mut(|number| unsafe { *number });
    self.drops[number as usize - 1].fetch_add(1, Ordering::Relaxed);
  }
}
