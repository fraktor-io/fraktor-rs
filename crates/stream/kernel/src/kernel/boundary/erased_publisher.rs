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

//! A typed [`Publisher`] seen by an island, whose elements have no type.

use alloc::boxed::Box;
use core::any::Any;

use super::{Publisher, Subscriber, Subscription};
use crate::kernel::{error::StreamError, sync::Arc};

/// Boxes the elements of a publisher of `T` for the boundary of an island.
pub(crate) struct ErasedPublisher<T> {
  inner: Arc<dyn Publisher<T>>,
}

struct BoxingSubscriber {
  inner: Arc<dyn Subscriber<Box<dyn Any + Send>>>,
}

impl<T: Send + 'static> ErasedPublisher<T> {
  pub(crate) fn erase(inner: Arc<dyn Publisher<T>>) -> Arc<dyn Publisher<Box<dyn Any + Send>>> {
    let erased: Box<dyn Publisher<Box<dyn Any + Send>>> = Box::new(Self { inner });
    Arc::from(erased)
  }
}

impl<T: Send + 'static> Publisher<Box<dyn Any + Send>> for ErasedPublisher<T> {
  fn subscribe(&self, subscriber: Arc<dyn Subscriber<Box<dyn Any + Send>>>) -> Result<(), StreamError> {
    let boxing: Box<dyn Subscriber<T>> = Box::new(BoxingSubscriber { inner: subscriber });
    self.inner.subscribe(Arc::from(boxing))
  }
}

impl<T: Send + 'static> Subscriber<T> for BoxingSubscriber {
  fn on_subscribe(&self, subscription: Arc<dyn Subscription>) -> Result<(), StreamError> {
    self.inner.on_subscribe(subscription)
  }

  fn on_next(&self, element: T) -> Result<(), StreamError> {
    self.inner.on_next(Box::new(element))
  }

  fn on_error(&self, error: StreamError) -> Result<(), StreamError> {
    self.inner.on_error(error)
  }

  fn on_complete(&self) -> Result<(), StreamError> {
    self.inner.on_complete()
  }
}
