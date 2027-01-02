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

//! External handle to a sink queue (`SinkQueueWithCancel`, `Sinks.scala:365-379`).

use super::{pull_future::PullPromise, PullFuture};
use crate::kernel::{
  error::{StreamDetachedError, StreamError},
  stage::callback::AsyncCallback,
};

/// A pull waiting in the stage's callback inbox; dropping it unprocessed fails the pull as detached.
pub(super) struct InboxPull<T>(Option<PullPromise<T>>);

impl<T> InboxPull<T> {
  pub(super) const fn take(&mut self) -> Option<PullPromise<T>> {
    self.0.take()
  }
}

impl<T> Drop for InboxPull<T> {
  fn drop(&mut self) {
    if let Some(promise) = self.0.take() {
      promise.complete(Err(StreamError::no_stack_trace(StreamDetachedError::default())));
    }
  }
}

pub(super) enum SinkQueueInput<T> {
  Pull(InboxPull<T>),
  Cancel,
}

/// Asynchronous pull handle materialized by `Sink.queue` (`SinkQueueWithCancel`).
pub struct SinkQueueWithCancel<T> {
  callback: AsyncCallback<SinkQueueInput<T>>,
}

impl<T> Clone for SinkQueueWithCancel<T> {
  fn clone(&self) -> Self {
    Self { callback: self.callback.clone() }
  }
}

impl<T: Send + 'static> SinkQueueWithCancel<T> {
  pub(super) const fn new(callback: AsyncCallback<SinkQueueInput<T>>) -> Self {
    Self { callback }
  }

  /// Requests the next element through the stage's callback inbox (`SinkQueue.pull`).
  ///
  /// The future resolves to `Some(element)`, to `None` once the stream completed, or to the
  /// stream failure. A pull on a stopped stage fails at once with [`StreamDetachedError`].
  #[must_use]
  pub fn pull(&self) -> PullFuture<T> {
    let (promise, future) = PullPromise::pair();
    drop(self.callback.invoke_with_feedback(SinkQueueInput::Pull(InboxPull(Some(promise)))));
    future
  }

  /// Cancels the stream (`SinkQueueWithCancel.cancel`).
  pub fn cancel(&self) {
    self.callback.invoke(SinkQueueInput::Cancel);
  }
}
