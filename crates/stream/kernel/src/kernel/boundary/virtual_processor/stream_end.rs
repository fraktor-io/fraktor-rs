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

//! How a publisher ended.

use alloc::boxed::Box;

use crate::kernel::{
  boundary::{NoopSubscription, Subscriber, Subscription},
  error::StreamError,
  sync::Arc,
};

/// The end that a publisher signalled.
#[derive(Clone)]
pub(super) enum StreamEnd {
  Completed,
  Failed(StreamError),
}

impl StreamEnd {
  /// Tells a subscriber that has its subscription.
  pub(super) fn tell<T>(self, subscriber: &dyn Subscriber<T>) -> Result<(), StreamError> {
    match self {
      | Self::Completed => subscriber.on_complete(),
      | Self::Failed(error) => subscriber.on_error(error),
    }
  }

  /// Tells a subscriber that has no subscription yet. A subscriber that fails is on its own
  /// (`EmptyPublisher`, `CompletedPublishers.scala:28-39`, `ErrorPublisher`, `:44-57`).
  pub(super) fn tell_unsubscribed<T>(self, subscriber: &dyn Subscriber<T>) {
    StreamError::run_cleanup(|| {
      let subscription: Box<dyn Subscription> = Box::new(NoopSubscription);
      subscriber.on_subscribe(Arc::from(subscription)).and_then(|()| self.tell(subscriber))
    });
  }
}
