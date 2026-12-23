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

use alloc::boxed::Box;
use alloc::vec::Vec;
use core::cell::Cell;
use core::time::Duration;
use std::rc::Rc;
use std::sync::{mpsc, Barrier, MutexGuard};
use std::thread;

use portable_atomic::{AtomicUsize, Ordering};

use super::SetOnce;
use crate::kernel::sync::Arc;
use crate::kernel::tests::dilated;

mod set_once_mbt_test;

const PATIENCE: Duration = Duration::from_secs(5);

/// A value that counts how often it is dropped.
#[derive(Debug)]
struct Counted(Arc<AtomicUsize>);

impl Drop for Counted {
  fn drop(&mut self) {
    self.0.fetch_add(1, Ordering::Relaxed);
  }
}

#[test]
fn a_slot_shows_nothing_until_it_is_set() {
  let slot = SetOnce::new();
  assert_eq!(slot.get(), None);

  assert_eq!(slot.set(Box::new(1)), Ok(&1));

  assert_eq!(slot.get(), Some(&1));
}

#[test]
fn the_first_value_stays_and_a_later_one_comes_back() {
  let slot = SetOnce::new();
  assert_eq!(slot.set(Box::new(1)), Ok(&1));

  assert_eq!(slot.set(Box::new(2)), Err(Box::new(2)));

  assert_eq!(slot.get(), Some(&1));
}

#[test]
fn a_slot_drops_the_value_it_keeps_once_and_never_the_one_it_handed_back() {
  let (kept, handed_back) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
  let drops = || (kept.load(Ordering::Relaxed), handed_back.load(Ordering::Relaxed));
  let slot = SetOnce::new();
  assert!(slot.set(Box::new(Counted(Arc::clone(&kept)))).is_ok());
  let second = slot.set(Box::new(Counted(Arc::clone(&handed_back))));
  assert_eq!(drops(), (0, 0));

  drop(second);
  assert_eq!(drops(), (0, 1), "the setter drops what came back");
  drop(slot);
  assert_eq!(drops(), (1, 1), "the slot drops what it keeps");
}

#[test]
fn a_slot_that_was_never_set_drops_nothing() {
  drop(SetOnce::<Counted>::new());
}

#[test]
fn a_slot_lives_in_a_static() {
  static SLOT: SetOnce<&str> = SetOnce::new();

  assert_eq!(SLOT.set(Box::new("first")), Ok(&"first"));

  assert_eq!(SLOT.get(), Some(&"first"));
}

#[test]
fn one_of_many_setters_wins_and_each_of_them_sees_its_value() {
  const SETTERS: usize = 8;
  let slot = SetOnce::new();
  let start = Barrier::new(SETTERS);
  let outcomes: Vec<(usize, bool, Option<usize>)> = thread::scope(|scope| {
    let setters: Vec<_> = (0..SETTERS)
      .map(|number| {
        let (slot, start) = (&slot, &start);
        scope.spawn(move || {
          start.wait();
          let won = match slot.set(Box::new(number)) {
            | Ok(kept) => *kept == number,
            | Err(handed_back) => {
              assert_eq!(*handed_back, number, "a setter gets its own value back");
              false
            },
          };
          (number, won, slot.get().copied())
        })
      })
      .collect();
    setters.into_iter().map(|setter| setter.join().expect("a setter")).collect()
  });

  let winners: Vec<usize> = outcomes.iter().filter(|(_, won, _)| *won).map(|(number, ..)| *number).collect();
  assert_eq!(winners.len(), 1, "{outcomes:?}");
  assert!(outcomes.iter().all(|(.., seen)| *seen == Some(winners[0])), "{outcomes:?}");
}

#[test]
fn a_setter_does_not_wait_for_one_that_is_still_making_its_value() {
  let slot = Arc::new(SetOnce::new());
  let (making, begun) = mpsc::channel();
  let (go_on, finish) = mpsc::channel();
  let slow = {
    let slot = Arc::clone(&slot);
    thread::spawn(move || {
      let set = slot.set(Box::new({
        making.send(()).expect("the test waits");
        finish.recv().expect("the test goes on")
      }));
      set.copied()
    })
  };
  begun.recv_timeout(dilated(PATIENCE)).expect("the slow setter begins to make its value");

  assert_eq!(slot.set(Box::new(2)), Ok(&2));

  go_on.send(1).expect("the slow setter waits");
  assert_eq!(slow.join().expect("the slow setter"), Err(Box::new(1)));
  assert_eq!(slot.get(), Some(&2));
}

#[test]
fn a_maker_may_use_the_slot_itself() {
  let slot = SetOnce::new();

  let outer = slot.set(Box::new({
    assert_eq!(slot.get(), None);
    assert_eq!(slot.set(Box::new(1)), Ok(&1));
    2
  }));

  assert_eq!(outer, Err(Box::new(2)));
  assert_eq!(slot.get(), Some(&1));
}

/// Implemented once for every type and once more for a `Send` one, so a call
/// that does not name the one it means compiles only for the other types.
trait StaysOnItsThread<Which> {
  fn holds() {}
}
impl<T> StaysOnItsThread<()> for T {}
impl<T: Send> StaysOnItsThread<Cell<()>> for T {}

/// As [`StaysOnItsThread`], for `Sync`.
trait IsNotShared<Which> {
  fn holds() {}
}
impl<T> IsNotShared<()> for T {}
impl<T: Sync> IsNotShared<Cell<()>> for T {}

#[test]
fn a_slot_crosses_threads_only_with_a_value_that_may() {
  fn is_shared<T: Send + Sync>() {}

  is_shared::<SetOnce<usize>>();
  <SetOnce<Rc<usize>> as StaysOnItsThread<_>>::holds();
  <SetOnce<Rc<usize>> as IsNotShared<_>>::holds();
  <SetOnce<Cell<usize>> as IsNotShared<_>>::holds();
  // A guard may be shared, but not dropped by another thread.
  <SetOnce<MutexGuard<'static, ()>> as StaysOnItsThread<_>>::holds();
  <SetOnce<MutexGuard<'static, ()>> as IsNotShared<_>>::holds();
}
