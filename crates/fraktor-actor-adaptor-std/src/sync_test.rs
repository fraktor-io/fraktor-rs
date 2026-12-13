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

//! Unit tests for [`StdLockFactory`](super::StdLockFactory).

use std::panic;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU32;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::sync::mpsc;
use std::sync::Arc;
use std::thread;

use fraktor_actor_port::sync::{LockFactory, RawLock};

use super::StdLockFactory;

mod std_raw_lock_mbt_test;

use std::vec::Vec;
#[test]
fn each_call_runs_the_section_once() {
  let lock = StdLockFactory.new_lock();
  let runs = AtomicU32::new(0);

  lock.lock(&mut || {
    runs.fetch_add(1, Ordering::SeqCst);
  });

  assert_eq!(runs.load(Ordering::SeqCst), 1);
}

// The unwind poisons the mutex; the lock ignores the poison and the next
// section runs.
#[test]
fn a_section_that_panics_does_not_stop_the_next_one() {
  let lock = StdLockFactory.new_lock();

  let unwound = panic::catch_unwind(panic::AssertUnwindSafe(|| lock.lock(&mut || panic!("inside the section"))));
  let ran = AtomicBool::new(false);
  lock.lock(&mut || ran.store(true, Ordering::SeqCst));

  assert!(unwound.is_err());
  assert!(ran.load(Ordering::SeqCst));
}

#[test]
fn two_sections_never_overlap() {
  let lock: Arc<dyn RawLock> = Arc::from(StdLockFactory.new_lock());
  let inside = Arc::new(AtomicU32::new(0));
  let overlaps = Arc::new(AtomicU32::new(0));
  let workers: Vec<_> = (0..8)
    .map(|_| {
      let (lock, inside, overlaps) = (Arc::clone(&lock), Arc::clone(&inside), Arc::clone(&overlaps));
      thread::spawn(move || {
        for _ in 0..2_000 {
          lock.lock(&mut || {
            if inside.fetch_add(1, Ordering::SeqCst) != 0 {
              overlaps.fetch_add(1, Ordering::SeqCst);
            }
            inside.fetch_sub(1, Ordering::SeqCst);
          });
        }
      })
    })
    .collect();
  for worker in workers {
    worker.join().expect("a worker");
  }

  assert_eq!(overlaps.load(Ordering::SeqCst), 0);
}

#[test]
fn try_lock_runs_the_section_once_on_a_free_lock() {
  let lock = StdLockFactory.new_lock();
  let runs = AtomicU32::new(0);

  let taken = lock.try_lock(&mut || {
    runs.fetch_add(1, Ordering::SeqCst);
  });

  assert!(taken);
  assert_eq!(runs.load(Ordering::SeqCst), 1);
}

#[test]
fn try_lock_from_inside_a_section_of_the_same_lock_fails_without_running() {
  let lock = StdLockFactory.new_lock();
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
  let lock: Arc<dyn RawLock> = Arc::from(StdLockFactory.new_lock());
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
fn try_lock_takes_the_lock_after_a_section_unwinds() {
  let lock = StdLockFactory.new_lock();

  let unwound = panic::catch_unwind(panic::AssertUnwindSafe(|| lock.lock(&mut || panic!("inside the section"))));
  let tried_unwound =
    panic::catch_unwind(panic::AssertUnwindSafe(|| lock.try_lock(&mut || panic!("inside the tried section"))));
  let ran = AtomicBool::new(false);
  let taken = lock.try_lock(&mut || ran.store(true, Ordering::SeqCst));

  assert!(unwound.is_err());
  assert!(tried_unwound.is_err());
  assert!(taken);
  assert!(ran.load(Ordering::SeqCst));
}

#[test]
fn more_threads_than_cores_lose_no_update_and_all_finish() {
  let threads = thread::available_parallelism().map_or(4, |cores| cores.get() * 4).min(64);
  let rounds: u64 = if cfg!(miri) { 20 } else { 2_000 };
  let lock: Arc<dyn RawLock> = Arc::from(StdLockFactory.new_lock());
  let count = Arc::new(AtomicU64::new(0));
  let workers: Vec<_> = (0..threads)
    .map(|_| {
      let (lock, count) = (Arc::clone(&lock), Arc::clone(&count));
      thread::spawn(move || {
        for _ in 0..rounds {
          lock.lock(&mut || {
            // A read and a separate write: two sections that overlapped would lose an update.
            let seen = count.load(Ordering::Relaxed);
            thread::yield_now();
            count.store(seen + 1, Ordering::Relaxed);
          });
        }
      })
    })
    .collect();
  for worker in workers {
    worker.join().expect("a worker");
  }

  assert_eq!(count.load(Ordering::SeqCst), threads as u64 * rounds);
}
