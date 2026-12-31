// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! An unbounded queue for logger actors that flushes remaining log events on
//! clean-up.

use alloc::collections::VecDeque;
use alloc::vec::Vec;
use core::mem;

use crate::kernel::actor::logging::std_out::{StandardOutLogger, StdOutLogger};
use crate::kernel::actor::logging::{Debug, Error, EventSink, Info, LogEvent, LogLevel, Warning};
use crate::kernel::collections::drop_one_by_one::DropOneByOne;
use crate::kernel::dispatch::message_queue::ClassifiedEnvelope;
use crate::kernel::dispatch::message_queue::MessageQueue;
use crate::kernel::message::Envelope;
use crate::kernel::message::Message;
use crate::kernel::sync::LockCell;
use fraktor_actor_port::sync::LockFactory;

/// An unbounded first-in, first-out queue for logger actors.
///
/// Mirrors `org.apache.pekko.event.LoggerMailbox`: normal operation is an
/// unbounded FIFO queue without deque support, and [`clean_up`](Self::clean_up)
/// drains every remaining message and forwards each [`LogEvent`] whose level
/// is within the active [`LogLevel`] to the configured [`EventSink`], or to
/// [`StandardOutLogger`] when no sink is installed, skipping out-of-level and
/// non-log messages rather than routing them to dead letters
/// (`LoggerMailbox.scala:52-74`, `reference.conf:775-776`).
pub struct LoggerQueue {
  envelopes: LockCell<VecDeque<Envelope>>,
}

impl LoggerQueue {
  /// Creates an empty logger queue guarded by a lock from `locks`.
  pub fn new(locks: &dyn LockFactory) -> Self {
    Self { envelopes: LockCell::new(locks.new_lock(), "LoggerQueue::envelopes", VecDeque::new()) }
  }

  /// Drains all remaining envelopes and emits every [`LogEvent`] with
  /// `event.level() <= log_level` to `sink`, or to [`StandardOutLogger`] when
  /// `sink` is `None`.
  ///
  /// Mirrors `LoggerMailbox.cleanUp` (`LoggerMailbox.scala:52-74`): when
  /// `log_level` is `None` or [`LogLevel::Off`], queued envelopes are still
  /// drained and discarded.
  pub fn clean_up(&self, log_level: Option<LogLevel>, sink: Option<&dyn EventSink>) {
    Self::flush_envelopes(DropOneByOne(self.drain()), log_level, sink);
  }

  /// Emits every [`LogEvent`] in `envelopes` with `event.level() <= log_level`
  /// to `sink`, or to [`StandardOutLogger`] when `sink` is `None`, outside any
  /// queue or mailbox lock (`LoggerMailbox.scala:52-74`).
  pub(crate) fn flush_envelopes(
    envelopes: DropOneByOne<Vec<Envelope>>,
    log_level: Option<LogLevel>,
    sink: Option<&dyn EventSink>,
  ) {
    let Some(max_level) = log_level.filter(|level| *level != LogLevel::Off) else {
      return;
    };
    for envelope in envelopes {
      if let Some(event) = as_log_event(envelope.message()) {
        if event.level() <= max_level {
          match sink {
            | Some(sink) => sink.publish(event),
            | None => StandardOutLogger.print(event),
          }
        }
      }
    }
  }
}

fn as_log_event(message: &Message) -> Option<&dyn LogEvent> {
  if let Some(event) = message.downcast_ref::<Error>() {
    return Some(event);
  }
  if let Some(event) = message.downcast_ref::<Warning>() {
    return Some(event);
  }
  if let Some(event) = message.downcast_ref::<Info>() {
    return Some(event);
  }
  if let Some(event) = message.downcast_ref::<Debug>() {
    return Some(event);
  }
  None
}

impl MessageQueue for LoggerQueue {
  fn enqueue_classified(&self, envelope: ClassifiedEnvelope) -> Result<(), Envelope> {
    let envelope = envelope.into_envelope();
    self.envelopes.with(|queue| queue.push_back(envelope));
    Ok(())
  }

  fn dequeue(&self) -> Option<Envelope> {
    self.envelopes.with(VecDeque::pop_front)
  }

  fn has_messages(&self) -> bool {
    self.envelopes.with(|queue| !queue.is_empty())
  }

  fn number_of_messages(&self) -> usize {
    self.envelopes.with(|queue| queue.len())
  }

  fn drain(&self) -> Vec<Envelope> {
    Vec::from(self.envelopes.with(mem::take))
  }
}
