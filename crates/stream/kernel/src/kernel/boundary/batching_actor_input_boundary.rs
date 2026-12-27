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

//! Batching island input boundary (`BatchingActorInputBoundary`,
//! `ActorGraphInterpreter.scala:153-325`).

use alloc::collections::VecDeque;

use fraktor_stream_kernel_domain::boundary::{InputBufferBudget, InputBufferConfig, InputBufferError};

use super::Subscription;
use crate::kernel::{error::StreamError, sync::Arc};

/// Ring-buffered input boundary enforcing `InputBufferBudget` prefetch and half-buffer batch
/// replenishment.
pub struct BatchingActorInputBoundary<T> {
  budget: InputBufferBudget,
  buffer: VecDeque<T>,
  upstream: Option<Arc<dyn Subscription>>,
  subscribed: bool,
  downstream_cancelled: bool,
  total_requested: u64,
  total_received: u64,
}

impl<T> BatchingActorInputBoundary<T> {
  /// Creates a new input boundary from a validated [`InputBufferConfig`].
  #[must_use]
  pub fn from_config(config: InputBufferConfig) -> Self {
    let capacity = config.max();
    Self {
      budget: InputBufferBudget::new(capacity),
      buffer: VecDeque::with_capacity(capacity as usize),
      upstream: None,
      subscribed: false,
      downstream_cancelled: false,
      total_requested: 0,
      total_received: 0,
    }
  }

  /// Validates `capacity` (must be positive and power of two) and creates a new input boundary.
  ///
  /// # Errors
  /// Returns [`InputBufferError`] if `capacity` is zero or not a power of two.
  pub fn try_new(capacity: u32) -> Result<Self, InputBufferError> {
    let config = InputBufferConfig::validate(1, capacity)?;
    Ok(Self::from_config(config))
  }

  /// Processes `onSubscribe` and prefetches `capacity` elements
  /// (`ActorGraphInterpreter.scala:285-300`).
  pub fn receive_subscribe(&mut self, subscription: Arc<dyn Subscription>) {
    if self.downstream_cancelled || self.budget.upstream_completed || self.subscribed {
      drop(subscription.cancel());
      return;
    }
    let (next_budget, prefetch) = self.budget.on_subscribe();
    self.budget = next_budget;
    self.subscribed = true;
    self.total_requested += u64::from(prefetch);
    let requested = subscription.request(i64::from(prefetch));
    self.upstream = Some(subscription);
    if requested.is_err() {
      self.cancel();
    }
  }

  /// Enqueues an incoming element; returns `Err` on buffer overrun
  /// (`ActorGraphInterpreter.scala:241-248`).
  ///
  /// # Errors
  /// Returns a stream error if upstream exceeds the available buffer capacity.
  pub fn receive_next(&mut self, element: T) -> Result<(), StreamError> {
    if self.downstream_cancelled || self.budget.upstream_completed {
      return Ok(());
    }
    let Some(next_budget) = self.budget.on_next() else {
      return Err(StreamError::from_message("Input buffer overrun"));
    };
    self.budget = next_budget;
    self.total_received += 1;
    self.buffer.push_back(element);
    Ok(())
  }

  /// Dequeues one buffered element and replenishes `batch_size` when `batch_remaining` reaches 0
  /// (`:209-223`).
  pub fn dequeue(&mut self) -> Option<T> {
    if self.downstream_cancelled {
      return None;
    }
    let (next_budget, replenish) = self.budget.on_dequeue()?;
    self.budget = next_budget;
    let element = self.buffer.pop_front();
    if replenish > 0 {
      self.total_requested += u64::from(replenish);
      if let Some(sub) = &self.upstream {
        if sub.request(i64::from(replenish)).is_err() {
          self.cancel();
        }
      }
    }
    element
  }

  /// Marks upstream completed (`ActorGraphInterpreter.scala:279-283`).
  pub fn receive_complete(&mut self) {
    self.budget = self.budget.on_complete();
  }

  /// Marks downstream cancelled, clears buffered elements, and cancels upstream if not yet completed (`:231-238`).
  pub fn cancel(&mut self) {
    if self.downstream_cancelled {
      return;
    }
    let was_completed = self.budget.upstream_completed;
    self.downstream_cancelled = true;
    self.budget = self.budget.on_cancel();
    self.buffer.clear();
    if let Some(sub) = self.upstream.take() {
      if !was_completed {
        drop(sub.cancel());
      }
    }
  }

  /// Returns the current [`InputBufferBudget`].
  #[must_use]
  pub const fn budget(&self) -> InputBufferBudget {
    self.budget
  }

  /// Returns whether upstream has subscribed.
  #[must_use]
  pub const fn is_subscribed(&self) -> bool {
    self.subscribed
  }

  /// Returns whether downstream has cancelled.
  #[must_use]
  pub const fn is_downstream_cancelled(&self) -> bool {
    self.downstream_cancelled
  }

  /// Returns total elements requested upstream so far.
  #[must_use]
  pub const fn total_requested(&self) -> u64 {
    self.total_requested
  }

  /// Returns total elements received from upstream so far.
  #[must_use]
  pub const fn total_received(&self) -> u64 {
    self.total_received
  }
}
