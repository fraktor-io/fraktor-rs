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

//! A queue condition that sleeps on a standard condition variable.

use std::collections::VecDeque;
use std::sync::Condvar;
use std::sync::Mutex;
use std::sync::MutexGuard;
use std::time::Duration;
use std::time::Instant;

use fraktor_actor_port::{ConditionTicket, QueueCondition};

use std::mem;

#[cfg(test)]
#[path = "condvar_queue_condition_test.rs"]
mod tests;

/// A [`QueueCondition`] whose waiters sleep on a [`Condvar`]. Signals reach
/// the waiters in the order they enrolled, as those of Java's
/// `ReentrantLock` condition do.
#[derive(Debug, Default)]
pub struct CondvarQueueCondition {
  waiters: Mutex<Waiters>,
  wakeup: Condvar,
}

#[derive(Debug, Default)]
struct Waiters {
  next: u64,
  enrolled: VecDeque<u64>,
  signalled: Vec<u64>,
}

impl Waiters {
  fn take_signal(&mut self, ticket: u64) -> bool {
    let Some(at) = self.signalled.iter().position(|signalled| *signalled == ticket) else {
      return false;
    };
    self.signalled.swap_remove(at);
    true
  }
}

impl CondvarQueueCondition {
  /// Creates a condition that no waiter has enrolled with.
  #[must_use]
  pub fn new() -> Self {
    Self::default()
  }

  fn lock(&self) -> MutexGuard<'_, Waiters> {
    self.waiters.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
  }
}

impl QueueCondition for CondvarQueueCondition {
  fn enroll(&self) -> ConditionTicket {
    let mut waiters = self.lock();
    let ticket = waiters.next;
    waiters.next = ticket.wrapping_add(1);
    waiters.enrolled.push_back(ticket);
    ConditionTicket::new(ticket)
  }

  fn await_signal(&self, ticket: ConditionTicket) {
    let mut waiters = self.lock();
    while !waiters.take_signal(ticket.value()) {
      waiters = self.wakeup.wait(waiters).unwrap_or_else(|poisoned| poisoned.into_inner());
    }
  }

  fn await_signal_for(&self, ticket: ConditionTicket, timeout: Duration) -> Duration {
    let start = Instant::now();
    let deadline = start.checked_add(timeout);
    let mut waiters = self.lock();
    loop {
      if waiters.take_signal(ticket.value()) {
        return timeout.saturating_sub(start.elapsed());
      }
      waiters = match deadline {
        | Some(deadline) => {
          let left = deadline.saturating_duration_since(Instant::now());
          if left.is_zero() {
            // The time ran out before any signal reached the ticket: leave
            // the waiters, so that a later signal goes to the next one.
            waiters.enrolled.retain(|enrolled| *enrolled != ticket.value());
            return Duration::ZERO;
          }
          match self.wakeup.wait_timeout(waiters, left) {
            | Ok((guard, _)) => guard,
            | Err(poisoned) => poisoned.into_inner().0,
          }
        },
        | None => self.wakeup.wait(waiters).unwrap_or_else(|poisoned| poisoned.into_inner()),
      };
    }
  }

  fn signal(&self) {
    let mut waiters = self.lock();
    if let Some(ticket) = waiters.enrolled.pop_front() {
      waiters.signalled.push(ticket);
      drop(waiters);
      self.wakeup.notify_all();
    }
  }

  fn signal_all(&self) {
    let mut waiters = self.lock();
    if waiters.enrolled.is_empty() {
      return;
    }
    let enrolled = mem::take(&mut waiters.enrolled);
    waiters.signalled.extend(enrolled);
    drop(waiters);
    self.wakeup.notify_all();
  }
}
