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

//! Tests of the kernel's spin lock through the port's `RawLock`.

use std::panic;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::mpsc;
use std::thread;

use fraktor_actor_port::sync::{AcquireRefusal, LockFactory, RawLock};

use super::SpinLockFactory;
use crate::kernel::sync::Arc;

#[test]
fn try_lock_runs_the_section_once_on_a_free_lock() {
  let lock = SpinLockFactory.new_lock();
  let runs = AtomicU32::new(0);

  let taken = lock.try_lock(&mut || {
    runs.fetch_add(1, Ordering::SeqCst);
  });

  assert!(taken);
  assert_eq!(runs.load(Ordering::SeqCst), 1);
}

#[test]
fn try_lock_from_inside_a_section_of_the_same_lock_fails_without_running() {
  let lock = SpinLockFactory.new_lock();
  let mut inner_taken = None;
  let inner_runs = AtomicU32::new(0);

  lock.lock(&mut || {
    inner_taken = Some(lock.try_lock(&mut || {
      inner_runs.fetch_add(1, Ordering::SeqCst);
    }));
  });

  assert_eq!(inner_taken, Some(false));
  assert_eq!(inner_runs.load(Ordering::SeqCst), 0);
}

#[test]
fn try_lock_fails_while_another_thread_holds_the_lock() {
  let lock: Arc<dyn RawLock> = Arc::from(SpinLockFactory.new_lock());
  let (held_tx, held_rx) = mpsc::channel();
  let (release_tx, release_rx) = mpsc::channel::<()>();
  let holder = {
    let lock = Arc::clone(&lock);
    thread::spawn(move || {
      lock.lock(&mut || {
        held_tx.send(()).expect("the test waits");
        release_rx.recv().expect("the test releases");
      });
    })
  };
  held_rx.recv().expect("the holder takes the lock");
  let runs = AtomicU32::new(0);

  let taken = lock.try_lock(&mut || {
    runs.fetch_add(1, Ordering::SeqCst);
  });
  release_tx.send(()).expect("the holder waits");
  holder.join().expect("the holder");

  assert!(!taken);
  assert_eq!(runs.load(Ordering::SeqCst), 0);
  assert!(lock.try_lock(&mut || {}), "the lock is free once the holder's section ends");
}

#[test]
fn try_lock_succeeds_after_a_section_unwinds() {
  let lock = SpinLockFactory.new_lock();

  let unwound = panic::catch_unwind(panic::AssertUnwindSafe(|| lock.lock(&mut || panic!("inside the section"))));
  let tried_unwound =
    panic::catch_unwind(panic::AssertUnwindSafe(|| lock.try_lock(&mut || panic!("inside the tried section"))));

  assert!(unwound.is_err());
  assert!(tried_unwound.is_err());
  assert!(lock.try_lock(&mut || {}));
}

// Taken without a section, the lock is held as if one ran, for the thread that
// took it too, until `release`.
#[test]
fn a_lock_taken_with_try_acquire_is_held_until_release() {
  let lock = SpinLockFactory.new_lock();

  assert_eq!(lock.try_acquire(), Ok(()));
  assert_eq!(lock.try_acquire(), Err(AcquireRefusal::Held));
  assert!(!lock.try_lock(&mut || panic!("a section ran in a held lock")));
  // SAFETY: the first `try_acquire` took the lock on this thread.
  unsafe { lock.release() };

  assert!(lock.try_lock(&mut || {}), "the lock is free again");
}

#[test]
fn try_acquire_takes_nothing_while_a_section_runs() {
  let lock = SpinLockFactory.new_lock();
  let mut taken = None;

  lock.lock(&mut || taken = Some(lock.try_acquire()));

  assert_eq!(taken, Some(Err(AcquireRefusal::Held)));
  assert!(lock.try_lock(&mut || {}), "the section let the lock go");
}
