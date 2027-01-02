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

//! External handle to a backpressured source queue (`QueueSource.scala:42-237`).

use super::{offer_future::OfferPromise, OfferFuture};
use crate::kernel::{
  buffer::release,
  error::{StreamDetachedError, StreamError},
  stage::callback::{AsyncCallback, AsyncFeedback, FeedbackPromise},
};

pub(super) struct InboxOffer<T>(Option<(T, OfferPromise)>);

impl<T> InboxOffer<T> {
  pub(super) const fn new(element: T, promise: OfferPromise) -> Self {
    Self(Some((element, promise)))
  }

  pub(super) const fn take(&mut self) -> Option<(T, OfferPromise)> {
    self.0.take()
  }
}

impl<T> Drop for InboxOffer<T> {
  fn drop(&mut self) {
    if let Some((element, promise)) = self.0.take() {
      release(element);
      promise.complete(Err(StreamError::no_stack_trace(StreamDetachedError::default())));
    }
  }
}

pub(super) enum QueueInput<T> {
  Offer(InboxOffer<T>),
  Completion,
  Failure(StreamError),
}

/// Asynchronous source queue handle with completion and failure signals (`SourceQueueWithComplete`).
pub struct SourceQueueWithComplete<T> {
  callback: AsyncCallback<QueueInput<T>>,
  watch_completion: FeedbackPromise,
}

impl<T> Clone for SourceQueueWithComplete<T> {
  fn clone(&self) -> Self {
    Self { callback: self.callback.clone(), watch_completion: self.watch_completion.clone() }
  }
}

impl<T: Send + 'static> SourceQueueWithComplete<T> {
  pub(super) const fn new(callback: AsyncCallback<QueueInput<T>>, watch_completion: FeedbackPromise) -> Self {
    Self { callback, watch_completion }
  }

  /// Offers `element` asynchronously through the stage's callback inbox (`SourceQueue.offer`).
  #[must_use]
  pub fn offer(&self, element: T) -> OfferFuture {
    let (promise, future) = OfferPromise::pair();
    drop(self.callback.invoke_with_feedback(QueueInput::Offer(InboxOffer::new(element, promise))));
    future
  }

  /// Signals normal completion after buffered and pending offers drain (`SourceQueueWithComplete.complete`).
  pub fn complete(&self) {
    self.callback.invoke(QueueInput::Completion);
  }

  /// Fails the stream with `error` (`SourceQueueWithComplete.fail`).
  pub fn fail(&self, error: StreamError) {
    self.callback.invoke(QueueInput::Failure(error));
  }

  /// Returns a future that resolves when the source queue completes or fails (`watchCompletion`).
  #[must_use]
  pub fn watch_completion(&self) -> AsyncFeedback {
    self.watch_completion.feedback()
  }
}
