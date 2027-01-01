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

//! A first-in, first-out queue that holds at most a given number of envelopes
//! and lets a sender wait for room.

use alloc::{boxed::Box, collections::VecDeque, vec::Vec};
use core::{mem, time::Duration};

use fraktor_actor_port::{execution_host, sync::LockFactory, WakeSignal};

use crate::kernel::{
  actor::dispatch_settings::PushTimeout,
  dispatch::message_queue::{ClassifiedEnvelope, MessageQueue, PushWaitDecision},
  drop_one_by_one::DropOneByOne,
  message::Envelope,
  sync::{Arc, LockCell},
};

#[cfg(test)]
#[path = "blocking_bounded_queue_test.rs"]
mod tests;

/// The longest one sleep of a waiting sender. A longer push time-out is
/// waited out in several sleeps, as a signal on a clock with a range, such as
/// `Instant`, cannot take a sleep as long as any duration.
const LONGEST_SLEEP: Duration = Duration::from_secs(1);

/// The signal one waiting sender sleeps on.
pub(crate) type RoomSignal = Arc<Box<dyn WakeSignal>>;

struct Held {
  envelopes: DropOneByOne<VecDeque<Envelope>>,
  waiting: Vec<RoomSignal>,
}

/// A first-in, first-out queue with a capacity, at which a sender that finds
/// it full waits for room for at most its push time-out.
///
/// Mirrors `org.apache.pekko.dispatch.BoundedMailbox.MessageQueue`, a
/// `LinkedBlockingQueue` whose `enqueue` offers the envelope for `pushTimeOut`
/// and sends it to dead letters when the offer times out. Here the offer that
/// does not wait is [`enqueue_classified`](MessageQueue::enqueue_classified),
/// and the wait is [`wait_for_room`](MessageQueue::wait_for_room), which the
/// mailbox calls outside the offer. Every dequeue that takes an envelope wakes
/// all the waiting senders, as `notFull` is signalled, and so does
/// [`wake_waiting_senders`](MessageQueue::wake_waiting_senders), which a
/// closing mailbox calls after its drain.
///
/// The kernel does not block: a waiting sender sleeps on a signal of its own
/// from the execution host (`ExecutionHost::new_wait_signal`), and measures
/// the time on the host's wait clock (`ExecutionHost::wait_time`). On a host
/// without a clock or a signal, a sender cannot wait, and a full queue turns
/// the envelope away at once, as with a push time-out of zero.
pub struct BlockingBoundedQueue {
  capacity: usize,
  push_time_out: PushTimeout,
  held: LockCell<Held>,
}

impl BlockingBoundedQueue {
  /// Creates an empty queue that holds at most `capacity` envelopes, at which
  /// a sender waits for room for at most `push_time_out`, guarded by a lock
  /// from `locks`. A push time-out of zero never waits.
  pub fn new(capacity: usize, push_time_out: Duration, locks: &dyn LockFactory) -> Self {
    Self::with_push_timeout(capacity, PushTimeout::from_duration(push_time_out), locks)
  }

  /// Creates an empty queue that holds at most `capacity` envelopes with the
  /// given [`PushTimeout`] policy (immediate, finite, or infinite), guarded by
  /// a lock from `locks`.
  pub fn with_push_timeout(capacity: usize, push_time_out: PushTimeout, locks: &dyn LockFactory) -> Self {
    Self {
      capacity,
      push_time_out,
      held: LockCell::new(
        locks.new_lock(),
        "BlockingBoundedQueue::held",
        Held { envelopes: DropOneByOne::default(), waiting: Vec::new() },
      ),
    }
  }

  /// Puts `signal` among the waiting senders when the queue is full, and
  /// returns whether it did. A sender whose signal is not put there has room.
  pub(crate) fn wait_on(&self, signal: &RoomSignal) -> bool {
    let capacity = self.capacity;
    self.held.with(|held| {
      if held.envelopes.len() < capacity {
        false
      } else {
        held.waiting.push(Arc::clone(signal));
        true
      }
    })
  }

  /// Takes `signal` out of the waiting senders, if a wake-up has not already.
  pub(crate) fn stop_waiting(&self, signal: &RoomSignal) {
    let removed = self.held.with(|held| {
      let at = held.waiting.iter().position(|waiting| Arc::ptr_eq(waiting, signal))?;
      Some(held.waiting.swap_remove(at))
    });
    drop(removed);
  }

  fn has_room(&self) -> bool {
    let capacity = self.capacity;
    self.held.with(|held| held.envelopes.len() < capacity)
  }

  fn wake(waiting: Vec<RoomSignal>) {
    for signal in waiting {
      signal.notify();
    }
  }
}

impl MessageQueue for BlockingBoundedQueue {
  fn enqueue_classified(&self, envelope: ClassifiedEnvelope) -> Result<(), Envelope> {
    let envelope = envelope.into_envelope();
    let capacity = self.capacity;
    self.held.with(|held| {
      if held.envelopes.len() < capacity {
        held.envelopes.push_back(envelope);
        Ok(())
      } else {
        Err(envelope)
      }
    })
  }

  fn wait_for_room(&self, spent: &mut Duration) -> bool {
    let host = execution_host();
    let host_start = host.wait_time();
    let host_signal = if host_start.is_some() { host.new_wait_signal() } else { None };
    let host_can_wait = host_start.is_some() && host_signal.is_some();
    match PushWaitDecision::decide(
      self.capacity,
      self.has_room(),
      self.push_time_out,
      *spent,
      host_can_wait,
      LONGEST_SLEEP,
    ) {
      | PushWaitDecision::RetryNow => true,
      | PushWaitDecision::GiveUp => false,
      | PushWaitDecision::Sleep(sleep) => {
        let (Some(start), Some(signal)) = (host_start, host_signal) else {
          return false;
        };
        let signal: RoomSignal = Arc::new(signal);
        if !self.wait_on(&signal) {
          return true;
        }
        signal.wait(sleep);
        self.stop_waiting(&signal);
        *spent = spent.saturating_add(host.wait_time().map_or(sleep, |end| end.saturating_sub(start)));
        true
      },
    }
  }

  fn dequeue(&self) -> Option<Envelope> {
    let (taken, waiting) = self.held.with(|held| {
      let taken = held.envelopes.pop_front();
      let waiting = if taken.is_some() { mem::take(&mut held.waiting) } else { Vec::new() };
      (taken, waiting)
    });
    Self::wake(waiting);
    taken
  }

  fn has_messages(&self) -> bool {
    self.held.with(|held| !held.envelopes.is_empty())
  }

  fn number_of_messages(&self) -> usize {
    self.held.with(|held| held.envelopes.len())
  }

  fn drain(&self) -> Vec<Envelope> {
    // The queue is swapped out whole, so a closed mailbox keeps no buffer
    // and no envelope is dropped inside the lock. The waiting senders are
    // woken later, by `wake_waiting_senders`.
    Vec::from(self.held.with(|held| mem::take(&mut held.envelopes)).into_inner())
  }

  fn wake_waiting_senders(&self) {
    Self::wake(self.held.with(|held| mem::take(&mut held.waiting)));
  }

  fn enqueue_first(&self, envelopes: Vec<Envelope>) -> Result<(), Vec<Envelope>> {
    let capacity = self.capacity;
    self.held.with(|held| {
      let mut refused = Vec::new();
      for envelope in envelopes.into_iter().rev() {
        if held.envelopes.len() < capacity {
          held.envelopes.push_front(envelope);
        } else {
          refused.push(envelope);
        }
      }
      if refused.is_empty() {
        Ok(())
      } else {
        Err(refused)
      }
    })
  }
}
