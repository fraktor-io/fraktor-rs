// SPDX-License-Identifier: Apache-2.0

//! A cell that lends its value to two readers and gives it away once (#2535).
//!
//! The cell is the kernel's own. loom sees its state and its list of waiters
//! ([`WATCHED`]), and the signals that the waiters sleep on are loom's. A wait
//! ends only when its signal is raised, so a reader that nobody wakes shows up
//! as a deadlock.

use alloc::vec::Vec;
use core::sync::atomic::{AtomicU32, Ordering};

use loom::cell::UnsafeCell;
use loom::thread;

use crate::kernel::sync::{Arc, LendCell};

/// The files whose atomics loom sees in these models.
pub const WATCHED: &[&str] = &["sync/lend_cell.rs", "sync/waiter_list.rs"];

/// Each reader changes the value while it has it, and the caller takes it
/// out. loom reports a causality violation when two of them reach the value
/// with nothing that orders one before the other.
pub fn readers_meet_a_taker<const READERS: usize>() {
  let drops = Arc::new(AtomicU32::new(0));
  let cell = Arc::new(LendCell::new(Read { times: UnsafeCell::new(0), drops: Arc::clone(&drops) }));
  // loom wants to see every atomic of the cell before the threads do.
  drop(cell.lend().expect("the value is inside"));
  let readers = [(); READERS].map(|()| {
    let cell = Arc::clone(&cell);
    thread::spawn(move || cell.lend().map(|lent| lent.read()))
  });

  let taken = cell.take().expect("nobody else takes the value");
  // Nothing but the cell orders the readers before this look: they are not
  // joined yet.
  let times = taken.times();

  let mut read: Vec<u32> = readers.into_iter().filter_map(|reader| reader.join().expect("a reader")).collect();
  read.sort_unstable();
  let expected: Vec<u32> = (1..=times).collect();
  assert_eq!(read, expected, "the readers before the taker read the value one after the other");
  assert!(cell.take().is_none() && cell.lend().is_none(), "the value is taken once");
  drop(cell);
  assert_eq!(drops.load(Ordering::Relaxed), 0, "the taker has the value");
  drop(taken);
  assert_eq!(drops.load(Ordering::Relaxed), 1, "the value is dropped once");
}

/// A reader waits for a value that another one has. loom does not see the
/// value, so what it can find is only a wake that got lost.
pub fn a_reader_waits_for_another() {
  let cell = Arc::new(LendCell::new(7_u32));
  // loom wants to see every atomic of the cell before the threads do.
  drop(cell.lend().expect("the value is inside"));
  let lent = cell.lend().expect("the value is inside");
  let reader = {
    let cell = Arc::clone(&cell);
    thread::spawn(move || cell.lend().map(|lent| *lent))
  };

  drop(lent);

  assert_eq!(reader.join().expect("the reader"), Some(7));
}

/// A value that counts its readers without an atomic, so only one context at
/// a time may have it.
struct Read {
  times: UnsafeCell<u32>,
  drops: Arc<AtomicU32>,
}

impl Read {
  fn read(&self) -> u32 {
    // SAFETY: whoever has the value has it alone, which loom checks.
    self.times.with_mut(|times| unsafe {
      *times += 1;
      *times
    })
  }

  fn times(&self) -> u32 {
    // SAFETY: as above.
    self.times.with(|times| unsafe { *times })
  }
}

impl Drop for Read {
  fn drop(&mut self) {
    self.drops.fetch_add(1, Ordering::Relaxed);
  }
}
