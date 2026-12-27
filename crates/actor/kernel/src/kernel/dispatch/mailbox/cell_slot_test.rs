// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Unit tests for the lock-free [`CellSlot`].

use alloc::boxed::Box;
use core::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::panic;
use std::sync::{mpsc, Arc};
use std::thread;

use super::CellSlot;
use crate::kernel::dispatch::mailbox::AcquireCell;

struct Tracked {
  id: usize,
  drops: Arc<AtomicUsize>,
}

impl Drop for Tracked {
  fn drop(&mut self) {
    self.drops.fetch_add(1, Ordering::SeqCst);
  }
}

#[test]
fn acquire_release_and_close_preserve_single_ownership() {
  let drops = Arc::new(AtomicUsize::new(0));
  let slot = CellSlot::new(Some(Box::new(Tracked { id: 7, drops: Arc::clone(&drops) })));
  assert!(slot.has_cell());

  let AcquireCell::Acquired(cell) = slot.acquire() else {
    panic!("expected parked cell");
  };
  assert_eq!(cell.id, 7);
  assert!(!slot.has_cell());
  assert!(matches!(slot.acquire(), AcquireCell::Occupied));

  assert!(slot.release(cell).is_none());
  assert!(slot.has_cell());

  let closed = slot.close().expect("closing a parked slot returns the cell");
  assert_eq!(closed.id, 7);
  assert!(!slot.has_cell());
  assert!(slot.close().is_none());
  assert!(matches!(slot.acquire(), AcquireCell::Closed));
  assert_eq!(drops.load(Ordering::SeqCst), 0);
  drop(closed);
  assert_eq!(drops.load(Ordering::SeqCst), 1);
}

#[test]
fn close_while_cell_is_out_causes_release_to_return_cell() {
  let drops = Arc::new(AtomicUsize::new(0));
  let slot = CellSlot::new(Some(Box::new(Tracked { id: 9, drops: Arc::clone(&drops) })));

  let AcquireCell::Acquired(cell) = slot.acquire() else {
    panic!("expected parked cell");
  };
  assert!(slot.close().is_none(), "cell is out with the run");
  assert!(!slot.has_cell());

  let returned = slot.release(cell).expect("closed slot refuses reinserted cell");
  assert_eq!(returned.id, 9);
  assert!(!slot.has_cell());
  drop(returned);
  assert_eq!(drops.load(Ordering::SeqCst), 1);
}

#[test]
fn close_while_borrowed_does_not_wait_and_the_borrower_gets_the_cell() {
  let drops = Arc::new(AtomicUsize::new(0));
  let slot = Arc::new(CellSlot::new(Some(Box::new(Tracked { id: 3, drops: Arc::clone(&drops) }))));
  let (entered_tx, entered_rx) = mpsc::channel();
  let (release_tx, release_rx) = mpsc::channel();

  let borrower = {
    let slot = Arc::clone(&slot);
    thread::spawn(move || {
      let mut orphan = None;
      let id = slot.with_cell_mut(
        |cell| {
          entered_tx.send(cell.id).unwrap();
          release_rx.recv().unwrap();
          cell.id
        },
        |cell| orphan = Some(cell),
      );
      (id, orphan)
    })
  };

  assert_eq!(entered_rx.recv().unwrap(), 3);
  assert!(slot.has_cell());
  // `close` transitions `BORROWED -> CLOSED` immediately without waiting.
  assert!(slot.close().is_none());
  assert!(!slot.has_cell());
  assert_eq!(drops.load(Ordering::SeqCst), 0);

  release_tx.send(()).unwrap();
  let (id, orphan) = borrower.join().unwrap();
  assert_eq!(id, Some(3));
  assert_eq!(drops.load(Ordering::SeqCst), 0, "the borrower has the cell");
  assert_eq!(orphan.expect("the closer did not get the cell").id, 3);
  assert_eq!(drops.load(Ordering::SeqCst), 1);
}

#[test]
fn unwind_inside_with_cell_mut_restores_slot() {
  let drops = Arc::new(AtomicUsize::new(0));
  let slot = CellSlot::new(Some(Box::new(Tracked { id: 11, drops: Arc::clone(&drops) })));

  let unwound = panic::catch_unwind(panic::AssertUnwindSafe(|| {
    slot.with_cell_mut(|_| panic!("boom"), drop);
  }));
  assert!(unwound.is_err());
  assert!(slot.has_cell());
  assert_eq!(slot.with_cell_mut(|cell| cell.id, drop), Some(11));
  assert_eq!(drops.load(Ordering::SeqCst), 0);
  drop(slot);
  assert_eq!(drops.load(Ordering::SeqCst), 1);
}

#[test]
fn zero_sized_cells_round_trip_cleanly() {
  static DROPPED: AtomicBool = AtomicBool::new(false);
  struct ZstCell;
  impl Drop for ZstCell {
    fn drop(&mut self) {
      DROPPED.store(true, Ordering::SeqCst);
    }
  }

  DROPPED.store(false, Ordering::SeqCst);
  let slot = CellSlot::new(Some(Box::new(ZstCell)));
  assert!(slot.has_cell());
  let AcquireCell::Acquired(cell) = slot.acquire() else {
    panic!("expected ZST cell");
  };
  assert!(!slot.has_cell());
  assert!(slot.release(cell).is_none());
  assert!(slot.has_cell());
  assert!(slot.with_cell_mut(|_| 42, drop) == Some(42));
  let closed = slot.close().expect("closing returns ZST cell");
  assert!(!DROPPED.load(Ordering::SeqCst));
  drop(closed);
  assert!(DROPPED.load(Ordering::SeqCst));
}
