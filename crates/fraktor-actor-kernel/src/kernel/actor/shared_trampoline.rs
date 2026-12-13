// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from
// Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The kernel's own implementation of the dead letter trampoline port.

use alloc::collections::VecDeque;

use fraktor_actor_port::sync::LockFactory;
use fraktor_actor_port::{DeadLetterJob, DeadLetterTrampoline};

use crate::kernel::sync::{LockCell, SpinLockFactory};

/// The kernel's trampoline: one flag and one queue behind a lock,
/// shared by every publication of one actor system.
///
/// The lock is held only while a job is taken from or added to the queue,
/// never while a job runs, so a publication raised inside a job queues
/// instead of waiting on the lock. This is the trampoline for an
/// environment driven by one execution subject: with several threads a
/// job queued by one thread may run on the thread that is already
/// running the queue.
use core::mem;
pub(crate) struct SharedTrampoline {
  state: LockCell<SharedState>,
}

struct SharedState {
  running: bool,
  queue: VecDeque<DeadLetterJob>,
}

impl SharedTrampoline {
  pub(crate) fn new() -> Self {
    let state = SharedState { running: false, queue: VecDeque::new() };
    Self { state: LockCell::new(SpinLockFactory.new_lock(), "SharedTrampoline::state", state) }
  }
}

impl DeadLetterTrampoline for SharedTrampoline {
  fn run(&self, job: DeadLetterJob) {
    let first = self.state.with(|state| {
      if state.running {
        state.queue.push_back(job);
        None
      } else {
        state.running = true;
        Some(job)
      }
    });
    let Some(job) = first else {
      return;
    };
    let mut guard = SharedGuard { state: &self.state, armed: true };
    job();
    loop {
      // The empty check and clearing the flag happen inside one lock
      // section: a job another thread queues in between would otherwise
      // be left in a queue nobody runs, with the flag already down. What
      // is still queued on the normal path stays queued for the next
      // outermost run; only an unwind discards it (the guard below).
      let next = self.state.with(|state| match state.queue.pop_front() {
        | Some(next) => Some(next),
        | None => {
          state.running = false;
          None
        },
      });
      match next {
        | Some(next) => next(),
        | None => break,
      }
    }
    guard.armed = false;
    drop(guard);
  }
}

/// On an unwind, clears the flag and discards whatever is still queued,
/// so a panicking subscriber does not leave every later publication of
/// the system queued for ever. The queued jobs are taken out under the
/// lock and dropped after it is released: dropping one while holding it
/// could re-enter this trampoline and wait on the lock for ever.
struct SharedGuard<'a> {
  state: &'a LockCell<SharedState>,
  armed: bool,
}

impl Drop for SharedGuard<'_> {
  fn drop(&mut self) {
    if !self.armed {
      return;
    }
    let queued = self.state.with(|state| {
      state.running = false;
      mem::take(&mut state.queue)
    });
    drop(queued);
  }
}
