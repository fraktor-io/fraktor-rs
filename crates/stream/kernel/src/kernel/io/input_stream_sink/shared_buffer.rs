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

//! The bounded queue between `asInputStream`'s stage and its reader (`LinkedBlockingDeque` of
//! `InputStreamSinkStage.scala:64`).

use alloc::collections::VecDeque;
use core::{mem, task::Waker};

use super::StreamToAdapterMessage;
use crate::kernel::sync::LockCell;

/// The queue of `max_buffer + 2` entries and the waker of the reader waiting on it.
pub(super) struct SharedBuffer {
  messages: VecDeque<StreamToAdapterMessage>,
  capacity: usize,
  reader: Option<Waker>,
  completion_signalled: bool,
}

impl SharedBuffer {
  /// An empty queue with room for `max_buffer` elements, `Initialized` and a terminal entry.
  pub(super) fn new(max_buffer: usize) -> Self {
    let capacity = max_buffer.saturating_add(2);
    Self { messages: VecDeque::with_capacity(capacity), capacity, reader: None, completion_signalled: false }
  }

  /// Free entries (`remainingCapacity`).
  pub(super) fn remaining_capacity(&self) -> usize {
    self.capacity.saturating_sub(self.messages.len())
  }

  /// Queues `message` and returns the waiting reader's waker, to wake once the lock is released.
  pub(super) fn offer(&mut self, message: StreamToAdapterMessage) -> Option<Waker> {
    self.messages.push_back(message);
    self.reader.take()
  }

  /// Queues the terminal `message` of an upstream completion or failure
  /// (`InputStreamSinkStage.scala:97-107`).
  pub(super) fn signal_completion(&mut self, message: StreamToAdapterMessage) -> Option<Waker> {
    self.completion_signalled = true;
    self.offer(message)
  }

  /// Queues `Failed` unless upstream already signalled completion (`InputStreamSinkStage.scala:109-111`).
  pub(super) fn signal_stop(&mut self, failure: impl FnOnce() -> StreamToAdapterMessage) -> Option<Waker> {
    if self.completion_signalled {
      return None;
    }
    self.signal_completion(failure())
  }

  /// Takes the next entry, or registers `waker` to be woken by the next one (`poll(timeout)`).
  pub(super) fn poll(&mut self, waker: &mut Option<Waker>) -> (Option<StreamToAdapterMessage>, Option<Waker>) {
    match self.messages.pop_front() {
      | Some(message) => (Some(message), None),
      | None => (None, mem::replace(&mut self.reader, waker.take())),
    }
  }

  /// Takes the next entry without waiting (`poll()`).
  pub(super) fn try_poll(&mut self) -> Option<StreamToAdapterMessage> {
    self.messages.pop_front()
  }

  /// Runs `section` on the queue and wakes the reader it returns after the lock is released.
  pub(super) fn notify(cell: &LockCell<Self>, section: impl FnOnce(&mut Self) -> Option<Waker>) {
    if let Some(waker) = cell.with(section) {
      waker.wake();
    }
  }
}
