// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Sans-IO producer/consumer send queue, its injected buffer, and lifecycle errors (`SendQueue.scala`).
//!
//! Sans-IO producer/consumer send queue with wakeup signaling (`SendQueue.scala`).

mod send_queue_buffer;
mod send_queue_error;
mod send_queue_handle;
mod send_queue_stage;

pub use send_queue_buffer::SendQueueBuffer;
pub use send_queue_error::SendQueueError;
pub(crate) use send_queue_handle::SendQueueHandle;
pub(crate) use send_queue_stage::SendQueueStage;

use alloc::vec::Vec;
use core::mem::replace;

/// Demand-driven send queue decoupling producer `offer` calls from downstream consumption.
#[derive(Debug, Default)]
pub struct SendQueue<T> {
  queue: Option<SendQueueBuffer<T>>,
  demand: usize,
  need_wakeup: bool,
  wakeup_signaled: bool,
  stopped: bool,
}

impl<T> SendQueue<T> {
  /// Creates a new uninjected send queue.
  #[must_use]
  pub const fn new() -> Self {
    Self { queue: None, demand: 0, need_wakeup: false, wakeup_signaled: false, stopped: false }
  }

  /// Injects the backing [`SendQueueBuffer`]; returns `Ok(true)` if consumer wakeup is needed.
  ///
  /// # Errors
  ///
  /// Returns [`SendQueueError::Stopped`] or [`SendQueueError::AlreadyInjected`].
  pub fn inject(&mut self, queue: SendQueueBuffer<T>) -> Result<bool, SendQueueError> {
    if self.stopped {
      return Err(SendQueueError::Stopped);
    }
    if self.queue.is_some() {
      return Err(SendQueueError::AlreadyInjected);
    }
    let should_wake = self.demand > 0 && !queue.is_empty();
    self.queue = Some(queue);
    self.need_wakeup = true;
    self.wakeup_signaled |= should_wake;
    Ok(should_wake)
  }

  /// Offers `message` to the injected queue, signaling wakeup when the consumer is waiting.
  ///
  /// # Errors
  ///
  /// Returns `Err((error, message))` with [`SendQueueError::Stopped`],
  /// [`SendQueueError::NotInjected`], or [`SendQueueError::Full`], preserving `message` for the caller.
  pub fn offer(&mut self, message: T) -> Result<(), (SendQueueError, T)> {
    if self.stopped {
      return Err((SendQueueError::Stopped, message));
    }
    let Some(queue) = self.queue.as_mut() else {
      return Err((SendQueueError::NotInjected, message));
    };
    queue.offer(message).map_err(|rejected| (SendQueueError::Full, rejected))?;
    if self.need_wakeup {
      self.need_wakeup = false;
      self.wakeup_signaled = true;
    }
    Ok(())
  }

  /// Adds downstream demand for `count` messages.
  pub const fn request(&mut self, count: usize) {
    if !self.stopped {
      self.demand = self.demand.saturating_add(count);
    }
  }

  /// Polls the next queued message when downstream demand is positive.
  pub fn poll_next(&mut self) -> Option<T> {
    if self.stopped || self.demand == 0 {
      return None;
    }
    let queue = self.queue.as_mut()?;
    if let Some(item) = queue.poll() {
      self.demand -= 1;
      self.need_wakeup = false;
      Some(item)
    } else {
      self.need_wakeup = true;
      None
    }
  }

  /// Drains all currently queued messages up to the outstanding downstream demand.
  pub fn drain_demanded(&mut self) -> Vec<T> {
    let mut drained = Vec::new();
    while let Some(item) = self.poll_next() {
      drained.push(item);
    }
    drained
  }

  /// Returns `true` when the consumer observed an empty queue and expects a wakeup on the next offer.
  #[must_use]
  pub const fn needs_wakeup(&self) -> bool {
    self.need_wakeup
  }

  /// Consumes and returns whether a wakeup signal is pending for the consumer.
  pub const fn take_wakeup(&mut self) -> bool {
    replace(&mut self.wakeup_signaled, false)
  }

  /// Returns `true` while the send queue has not been stopped.
  #[must_use]
  pub const fn is_enabled(&self) -> bool {
    !self.stopped
  }

  /// Stops the send queue and returns any undelivered messages for post-stop handling.
  pub fn stop(&mut self) -> Vec<T> {
    (self.stopped, self.demand, self.need_wakeup, self.wakeup_signaled) = (true, 0, false, false);
    self.queue.take().map_or_else(Vec::new, |mut queue| queue.drain_all())
  }
}
