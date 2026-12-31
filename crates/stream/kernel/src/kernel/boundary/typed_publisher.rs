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

//! The output of an island seen by a typed [`Subscriber`].

use alloc::boxed::Box;
use core::{any::Any, marker::PhantomData};

use super::{
  subscriber::{cancel_and_release, signal_and_release},
  Publisher, Subscriber, Subscription,
};
use crate::kernel::{
  error::StreamError,
  sync::{Arc, LockCell},
};

/// Gives the elements of an island their type `T` again.
pub(crate) struct TypedPublisher<T> {
  inner: Arc<dyn Publisher<Box<dyn Any + Send>>>,
  _element: PhantomData<fn() -> T>,
}

/// The two references that the last signal takes away.
type Ends<T> = (Option<Arc<dyn Subscriber<T>>>, Option<Arc<dyn Subscription>>);

struct UnboxingSubscriber<T> {
  /// Empty once the subscriber got its last signal.
  inner: LockCell<Option<Arc<dyn Subscriber<T>>>>,
  upstream: LockCell<Option<Arc<dyn Subscription>>>,
}

impl<T: Send + 'static> TypedPublisher<T> {
  pub(crate) fn of(inner: Arc<dyn Publisher<Box<dyn Any + Send>>>) -> Arc<dyn Publisher<T>> {
    let typed: Box<dyn Publisher<T>> = Box::new(Self { inner, _element: PhantomData });
    Arc::from(typed)
  }
}

impl<T: Send + 'static> Publisher<T> for TypedPublisher<T> {
  fn subscribe(&self, subscriber: Arc<dyn Subscriber<T>>) -> Result<(), StreamError> {
    let unboxing: Box<dyn Subscriber<Box<dyn Any + Send>>> =
      Box::new(UnboxingSubscriber { inner: LockCell::new(Some(subscriber)), upstream: LockCell::new(None) });
    self.inner.subscribe(Arc::from(unboxing))
  }
}

impl<T> UnboxingSubscriber<T> {
  fn end(&self) -> Ends<T> {
    (self.inner.with(Option::take), self.upstream.with(Option::take))
  }
}

impl<T: Send + 'static> Subscriber<Box<dyn Any + Send>> for UnboxingSubscriber<T> {
  fn on_subscribe(&self, subscription: Arc<dyn Subscription>) -> Result<(), StreamError> {
    drop(self.upstream.with(|upstream| upstream.replace(subscription.clone())));
    if let Some(inner) = self.inner.with(|inner| inner.clone()) {
      inner.on_subscribe(subscription)?;
    }
    Ok(())
  }

  fn on_next(&self, element: Box<dyn Any + Send>) -> Result<(), StreamError> {
    match element.downcast::<T>() {
      | Ok(element) => {
        if let Some(inner) = self.inner.with(|inner| inner.clone()) {
          inner.on_next(*element)?;
        }
      },
      | Err(_) => {
        // A stage may push another type than the one it declares (`TypedFlowStage`).
        let (inner, upstream) = self.end();
        let cancelled = cancel_and_release(upstream);
        let error = StreamError::from_message("ClassCastException: a stage pushed an element of another type");
        signal_and_release(inner, |inner| inner.on_error(error))?;
        cancelled?;
      },
    }
    Ok(())
  }

  fn on_error(&self, error: StreamError) -> Result<(), StreamError> {
    let (inner, upstream) = self.end();
    StreamError::run_cleanup(move || upstream);
    signal_and_release(inner, |inner| inner.on_error(error))
  }

  fn on_complete(&self) -> Result<(), StreamError> {
    let (inner, upstream) = self.end();
    StreamError::run_cleanup(move || upstream);
    signal_and_release(inner, |inner| inner.on_complete())
  }
}
