// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Locks whose sections a test counts, or lets a thread take one by one.
//!
//! Other threads can come in between any two sections of an operation. With
//! [`Sections::step_by_step`] a test decides what happens there, on the real
//! code and without waiting for a rare moment.

extern crate std;

use alloc::{boxed::Box, vec::Vec};
use core::{
  cell::RefCell,
  ptr,
  sync::atomic::{AtomicUsize, Ordering},
  time::Duration,
};
use std::{
  sync::{
    mpsc::{channel, Receiver, RecvTimeoutError, Sender},
    Mutex,
  },
  thread::{self, JoinHandle},
  thread_local,
};

use fraktor_actor_port::sync::{LockFactory, RawLock};

use super::{dilated, StdLockFactory};
use crate::kernel::sync::Arc;

/// How long a test waits for the thread it lets go on.
const PATIENCE: Duration = Duration::from_secs(20);

/// Makes locks whose sections a test can follow.
#[derive(Default)]
pub(crate) struct SectionLocks(Mutex<Vec<Arc<Sections>>>);

impl SectionLocks {
  /// Returns the sections of the one lock that `probe` takes.
  pub(crate) fn taken_by(&self, probe: impl FnOnce()) -> Arc<Sections> {
    let locks = self.0.lock().unwrap().clone();
    let before: Vec<usize> = locks.iter().map(|lock| lock.count()).collect();
    probe();
    let mut taken = locks.into_iter().zip(before).filter(|(lock, before)| lock.count() != *before);
    let (sections, _) = taken.next().expect("the probe takes a lock");
    assert!(taken.next().is_none(), "the probe takes one lock");
    sections
  }
}

impl LockFactory for SectionLocks {
  fn new_lock(&self) -> Box<dyn RawLock> {
    let sections = Arc::new(Sections::default());
    self.0.lock().unwrap().push(Arc::clone(&sections));
    Box::new(SectionLock { lock: StdLockFactory.new_lock(), sections })
  }
}

struct SectionLock {
  lock: Box<dyn RawLock>,
  sections: Arc<Sections>,
}

// SAFETY: `lock` keeps the contract. What a test does with the sections happens
// before the lock is taken or after it is left.
unsafe impl RawLock for SectionLock {
  fn lock(&self, section: &mut dyn FnMut()) {
    self.sections.await_turn();
    self.lock.lock(section);
    self.sections.0.fetch_add(1, Ordering::SeqCst);
  }

  fn try_lock(&self, section: &mut dyn FnMut()) -> bool {
    self.sections.await_turn();
    let ran = self.lock.try_lock(section);
    if ran {
      self.sections.0.fetch_add(1, Ordering::SeqCst);
    }
    ran
  }
}

/// The sections of one lock.
#[derive(Default)]
pub(crate) struct Sections(AtomicUsize);

impl Sections {
  /// Returns how many sections there were.
  pub(crate) fn count(&self) -> usize {
    self.0.load(Ordering::SeqCst)
  }

  /// Starts `work` on a thread of its own, which waits before each section of
  /// this lock until the test lets it go on.
  pub(crate) fn step_by_step(self: &Arc<Self>, work: impl FnOnce() + Send + 'static) -> Steps {
    let (arrive, arrived) = channel();
    let (go_on, turn) = channel();
    let gate = Gate { sections: Arc::clone(self), arrive, turn };
    let worker = thread::spawn(move || {
      GATE.set(Some(gate));
      work();
      drop(GATE.take());
    });
    let mut steps = Steps { worker: Some(worker), arrived, go_on };
    steps.await_worker();
    steps
  }

  fn await_turn(&self) {
    GATE.with_borrow(|gate| {
      if let Some(gate) = gate.as_ref().filter(|gate| ptr::eq(&*gate.sections, self)) {
        // A test that has let go of the steps lets the work run on.
        if gate.arrive.send(()).is_ok() {
          gate.turn.recv().ok();
        }
      }
    });
  }
}

thread_local! {
  /// Where the work of this thread waits, if a test takes it step by step.
  static GATE: RefCell<Option<Gate>> = const { RefCell::new(None) };
}

struct Gate {
  sections: Arc<Sections>,
  arrive: Sender<()>,
  turn: Receiver<()>,
}

/// Work that waits before its next section of a lock.
pub(crate) struct Steps {
  worker: Option<JoinHandle<()>>,
  arrived: Receiver<()>,
  go_on: Sender<()>,
}

impl Steps {
  /// Lets the work go on until it is about to take its next section. Returns
  /// `false` once the work is over.
  pub(crate) fn next(&mut self) -> bool {
    self.go_on.send(()).is_ok() && self.await_worker()
  }

  /// Lets the work come to its end.
  pub(crate) fn finish(mut self) {
    while self.next() {}
  }

  fn await_worker(&mut self) -> bool {
    match self.arrived.recv_timeout(dilated(PATIENCE)) {
      | Ok(()) => return true,
      | Err(RecvTimeoutError::Timeout) => panic!("the work waits for something the test holds"),
      | Err(RecvTimeoutError::Disconnected) => {},
    }
    if let Some(worker) = self.worker.take() {
      worker.join().expect("the work comes to its end");
    }
    false
  }
}
