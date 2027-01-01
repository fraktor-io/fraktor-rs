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

//! A bounded queue that hands out control messages before the others.

use alloc::boxed::Box;
use alloc::collections::VecDeque;
use alloc::vec::Vec;
use core::{mem, time::Duration};

use fraktor_actor_port::{execution_host, sync::LockFactory};

use crate::kernel::actor::dispatch_settings::PushTimeout;
use crate::kernel::dispatch::message_queue::RoomSignal;
use crate::kernel::dispatch::message_queue::{ClassifiedEnvelope, MessagePriority, MessageQueue, PushWaitDecision};
use crate::kernel::drop_one_by_one::DropOneByOne;
use crate::kernel::message::{Envelope, Message};
use crate::kernel::sync::{Arc, LockCell};
use crate::kernel::user_value::UserValue;

const LONGEST_SLEEP: Duration = Duration::from_secs(1);

/// Tells a control message from the others.
type IsControl = Box<dyn Fn(&Message) -> bool + Send + Sync>;

/// Two first-in, first-out queues sharing a combined capacity limit: control
/// messages, which go out first, and the rest.
///
/// Mirrors `org.apache.pekko.dispatch.BoundedControlAwareMailbox` with a push
/// time-out of zero: when the combined count of control and ordinary messages
/// reaches `capacity`, a new envelope is handed back at once so the mailbox
/// sends it to dead letters.
///
/// The predicate runs in [`classify`](MessageQueue::classify), outside
/// every lock (invariant I16).
pub struct BoundedControlAwareQueue {
  capacity: usize,
  push_time_out: PushTimeout,
  is_control: UserValue<IsControl>,
  queues: LockCell<Queues>,
}

const CONTROL: MessagePriority = MessagePriority::new(0);
const NORMAL: MessagePriority = MessagePriority::new(1);

#[derive(Default)]
struct Queues {
  control: DropOneByOne<VecDeque<Envelope>>,
  normal: DropOneByOne<VecDeque<Envelope>>,
  waiting: Vec<RoomSignal>,
}

impl BoundedControlAwareQueue {
  /// Creates an empty queue that holds at most `capacity` envelopes in total
  /// and sends the messages `is_control` accepts ahead of the others, with an
  /// immediate push time-out. A capacity of 0 rejects every envelope.
  pub fn new(
    capacity: usize,
    is_control: impl Fn(&Message) -> bool + Send + Sync + 'static,
    locks: &dyn LockFactory,
  ) -> Self {
    Self::with_push_timeout(capacity, PushTimeout::ZERO, is_control, locks)
  }

  /// Creates an empty control-aware bounded queue with the given
  /// [`PushTimeout`] policy (immediate, finite, or infinite).
  pub fn with_push_timeout(
    capacity: usize,
    push_time_out: PushTimeout,
    is_control: impl Fn(&Message) -> bool + Send + Sync + 'static,
    locks: &dyn LockFactory,
  ) -> Self {
    Self {
      capacity,
      push_time_out,
      is_control: UserValue::new(Box::new(is_control)),
      queues: LockCell::new(locks.new_lock(), "BoundedControlAwareQueue::queues", Queues::default()),
    }
  }

  fn has_room(&self) -> bool {
    let capacity = self.capacity;
    self.queues.with(|queues| queues.control.len() + queues.normal.len() < capacity)
  }

  fn wait_on(&self, signal: &RoomSignal) -> bool {
    let capacity = self.capacity;
    self.queues.with(|queues| {
      if queues.control.len() + queues.normal.len() < capacity {
        false
      } else {
        queues.waiting.push(Arc::clone(signal));
        true
      }
    })
  }

  fn stop_waiting(&self, signal: &RoomSignal) {
    let removed = self.queues.with(|queues| {
      let at = queues.waiting.iter().position(|waiting| Arc::ptr_eq(waiting, signal))?;
      Some(queues.waiting.swap_remove(at))
    });
    drop(removed);
  }

  fn wake(waiting: Vec<RoomSignal>) {
    for signal in waiting {
      signal.notify();
    }
  }
}

impl MessageQueue for BoundedControlAwareQueue {
  fn classify(&self, envelope: Envelope) -> ClassifiedEnvelope {
    let priority = if (self.is_control)(envelope.message()) { CONTROL } else { NORMAL };
    ClassifiedEnvelope::new(envelope, priority)
  }

  fn enqueue_classified(&self, envelope: ClassifiedEnvelope) -> Result<(), Envelope> {
    let control = envelope.priority() == CONTROL;
    let envelope = envelope.into_envelope();
    let capacity = self.capacity;
    self.queues.with(|queues| {
      if queues.control.len() + queues.normal.len() < capacity {
        if control {
          queues.control.push_back(envelope);
        } else {
          queues.normal.push_back(envelope);
        }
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
    let (taken, waiting) = self.queues.with(|queues| {
      let taken = queues.control.pop_front().or_else(|| queues.normal.pop_front());
      let waiting = if taken.is_some() { mem::take(&mut queues.waiting) } else { Vec::new() };
      (taken, waiting)
    });
    Self::wake(waiting);
    taken
  }

  fn has_messages(&self) -> bool {
    self.queues.with(|queues| !queues.control.is_empty() || !queues.normal.is_empty())
  }

  fn number_of_messages(&self) -> usize {
    self.queues.with(|queues| queues.control.len() + queues.normal.len())
  }

  fn drain(&self) -> Vec<Envelope> {
    let (control, normal) = self.queues.with(|queues| (mem::take(&mut queues.control), mem::take(&mut queues.normal)));
    control.into_iter().chain(normal).collect()
  }

  fn wake_waiting_senders(&self) {
    Self::wake(self.queues.with(|queues| mem::take(&mut queues.waiting)));
  }
}
