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
use alloc::vec::Vec;

use fraktor_actor_port::sync::LockFactory;
use fraktor_actor_port::{DeadLetterJob, DeadLetterTrampoline};

use crate::kernel::drop_one_by_one::DropOneByOne;
use crate::kernel::sync::{LockCell, OwnerRecord, SpinLockFactory};

#[cfg(test)]
#[path = "shared_trampoline_test.rs"]
mod tests;

/// The kernel's default dead-letter trampoline: one FIFO queue per active
/// execution context behind a short lock.
///
/// The lock is held only while taking or enqueuing a job, never while a job
/// runs. Each execution context named by the host (`OwnerRecord::caller`)
/// runs its own outermost publication synchronously on the originating thread,
/// matching Apache Pekko v2.0.0 (`ActorRef.scala:705-715`,
/// `EventBus.scala:174-187`), while nested publications on the same context
/// queue onto that context's own deque. On a host that cannot name contexts
/// (`None`), all publications share the single `None` slot.
pub(crate) struct SharedTrampoline {
  state: LockCell<SharedState>,
}

struct SharedState {
  active: Vec<(Option<usize>, VecDeque<DeadLetterJob>)>,
}

impl SharedTrampoline {
  pub(crate) fn new() -> Self {
    let state = SharedState { active: Vec::new() };
    Self { state: LockCell::new(SpinLockFactory.new_lock(), "SharedTrampoline::state", state) }
  }
}

impl DeadLetterTrampoline for SharedTrampoline {
  fn run(&self, job: DeadLetterJob) {
    let context = OwnerRecord::caller();
    let first = self.state.with(|state| {
      if let Some((_, queue)) = state.active.iter_mut().find(|(id, _)| *id == context) {
        queue.push_back(job);
        None
      } else {
        state.active.push((context, VecDeque::new()));
        Some(job)
      }
    });
    let Some(job) = first else {
      return;
    };
    let mut guard = SharedGuard { state: &self.state, context, armed: true };
    job();
    loop {
      let next = self.state.with(|state| {
        let index = state.active.iter().position(|(id, _)| *id == context)?;
        match state.active[index].1.pop_front() {
          | Some(next) => Some(next),
          | None => {
            state.active.swap_remove(index);
            None
          },
        }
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

/// On an unwind, removes only this context's active slot and discards only
/// its queued jobs, leaving every other execution context's publications
/// intact. The queued jobs are taken out under the lock and dropped after it
/// is released: dropping one while holding it could re-enter this trampoline
/// and wait on the lock for ever. Each job goes by itself, because a second
/// panic during the unwind would end the process.
struct SharedGuard<'a> {
  state: &'a LockCell<SharedState>,
  context: Option<usize>,
  armed: bool,
}

impl Drop for SharedGuard<'_> {
  fn drop(&mut self) {
    if !self.armed {
      return;
    }
    let queued = self.state.with(|state| {
      state.active.iter().position(|(id, _)| *id == self.context).map(|index| state.active.swap_remove(index).1)
    });
    drop(queued.map(DropOneByOne));
  }
}
