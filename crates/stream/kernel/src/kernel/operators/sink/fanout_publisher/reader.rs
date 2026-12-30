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

//! A subscriber with its place in the buffer (`SubscriptionWithCursor`, `SubscriberManagement.scala:49-61`).

use fraktor_stream_domain::boundary::BoundaryDemand;

use crate::kernel::{boundary::Subscriber, buffer::RingCursor, error::StreamError, sync::Arc};

/// One registered subscriber.
pub(super) struct Reader<T> {
  /// Tells the subscriptions of one publisher apart, as their identity does upstream.
  pub(super) id: u64,
  pub(super) subscriber: Arc<dyn Subscriber<T>>,
  /// Requested elements that it has not got yet (`totalDemand`).
  pub(super) demand: BoundaryDemand,
  cursor: u64,
}

impl<T> Reader<T> {
  pub(super) const fn new(id: u64, subscriber: Arc<dyn Subscriber<T>>) -> Self {
    Self { id, subscriber, demand: BoundaryDemand::zero(), cursor: 0 }
  }
}

impl<T> Clone for Reader<T> {
  fn clone(&self) -> Self {
    Self { id: self.id, subscriber: self.subscriber.clone(), demand: self.demand, cursor: self.cursor }
  }
}

impl<T> RingCursor for Reader<T> {
  fn cursor(&self) -> u64 {
    self.cursor
  }

  fn set_cursor(&mut self, index: u64) {
    self.cursor = index;
  }
}

/// Signals a subscriber. A panic is a failure as well (`tryOnNext` and its siblings,
/// `ReactiveStreamsCompliance.scala:84-126`).
pub(super) fn signal(call: impl FnOnce() -> Result<(), StreamError>) -> Result<(), StreamError> {
  StreamError::catching(call).flatten()
}
