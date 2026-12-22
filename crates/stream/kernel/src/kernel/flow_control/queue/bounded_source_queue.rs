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

//! External handle to a bounded source queue (`BoundedSourceQueue.scala:29-183`).

#[cfg(test)]
#[path = "bounded_source_queue_test.rs"]
mod tests;

use alloc::collections::VecDeque;

use super::QueueOfferResult;
use crate::kernel::{
  error::StreamError,
  stage::callback::AsyncCallback,
  sync::{Arc, LockCell},
};

pub(super) enum BoundedState {
  Running,
  NeedsActivation,
  Done(QueueOfferResult),
}

pub(super) struct BoundedQueueCore<T> {
  pub(super) buffer: VecDeque<T>,
  pub(super) capacity: usize,
  pub(super) state: BoundedState,
  pub(super) activation: Option<AsyncCallback<()>>,
}

impl<T> BoundedQueueCore<T> {
  pub(super) const fn new(capacity: usize) -> Self {
    Self { buffer: VecDeque::new(), capacity, state: BoundedState::Running, activation: None }
  }
}

/// Non-blocking bounded source queue handle (`BoundedSourceQueue`).
///
/// Offers return immediately with [`QueueOfferResult::Enqueued`], [`QueueOfferResult::Dropped`],
/// [`QueueOfferResult::QueueClosed`], or [`QueueOfferResult::Failure`]. All callbacks and
/// discarded elements are invoked or dropped outside internal locks.
pub struct BoundedSourceQueue<T> {
  core: Arc<LockCell<BoundedQueueCore<T>>>,
}

impl<T> Clone for BoundedSourceQueue<T> {
  fn clone(&self) -> Self {
    Self { core: self.core.clone() }
  }
}

impl<T: Send + 'static> BoundedSourceQueue<T> {
  pub(super) const fn new(core: Arc<LockCell<BoundedQueueCore<T>>>) -> Self {
    Self { core }
  }

  /// Offers `element` into the bounded queue (`BoundedSourceQueue.offer`).
  pub fn offer(&self, element: T) -> QueueOfferResult {
    let (result, callback, rejected) = self.core.with(|core| match &core.state {
      | BoundedState::Done(done) => (done.clone(), None, Some(element)),
      | BoundedState::Running | BoundedState::NeedsActivation => {
        if core.buffer.len() >= core.capacity {
          return (QueueOfferResult::Dropped, None, Some(element));
        }
        core.buffer.push_back(element);
        let callback = if matches!(core.state, BoundedState::NeedsActivation) {
          core.state = BoundedState::Running;
          core.activation.clone()
        } else {
          None
        };
        (QueueOfferResult::Enqueued, callback, None)
      },
    });
    drop(rejected);
    if let Some(cb) = callback {
      cb.invoke(());
    }
    result
  }

  /// Completes the queue after draining buffered elements (`BoundedSourceQueue.complete`).
  ///
  /// # Errors
  /// Returns [`StreamError`] if already completed, failed, or cancelled.
  pub fn complete(&self) -> Result<(), StreamError> {
    self.set_done(QueueOfferResult::QueueClosed)
  }

  /// Fails the queue and drops buffered elements (`BoundedSourceQueue.fail`).
  ///
  /// # Errors
  /// Returns [`StreamError`] if already completed, failed, or cancelled.
  pub fn fail(&self, error: StreamError) -> Result<(), StreamError> {
    self.set_done(QueueOfferResult::Failure(error))
  }

  /// Returns the number of elements currently buffered (`BoundedSourceQueue.size`).
  #[must_use]
  pub fn size(&self) -> usize {
    self.core.with(|core| core.buffer.len())
  }

  /// Returns whether `complete`, `fail`, or downstream cancellation has completed the queue.
  #[must_use]
  pub fn is_completed(&self) -> bool {
    self.core.with(|core| matches!(core.state, BoundedState::Done(_)))
  }

  fn set_done(&self, done: QueueOfferResult) -> Result<(), StreamError> {
    match self.core.with(|core| {
      if matches!(core.state, BoundedState::Done(_)) {
        return Err(done);
      }
      core.state = BoundedState::Done(done);
      Ok(core.activation.clone())
    }) {
      | Ok(callback) => {
        if let Some(callback) = callback {
          callback.invoke(());
        }
        Ok(())
      },
      | Err(rejected) => {
        drop(rejected);
        Err(StreamError::from_message("IllegalStateException: Stream is already completed"))
      },
    }
  }
}
