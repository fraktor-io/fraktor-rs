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

//! Subscriber that immediately cancels its subscription (`CancellingSubscriber`,
//! `StreamLayout.scala:525`).

use core::marker::PhantomData;

use super::{Subscriber, Subscription};
use crate::kernel::{error::StreamError, sync::Arc};

/// Immediately cancels any subscription it receives (used by `SubscriptionTimeoutMode::Cancel`).
pub struct CancellingSubscriber<T> {
  _marker: PhantomData<fn() -> T>,
}

impl<T> CancellingSubscriber<T> {
  /// Creates a new `CancellingSubscriber`.
  #[must_use]
  pub const fn new() -> Self {
    Self { _marker: PhantomData }
  }
}

impl<T> Default for CancellingSubscriber<T> {
  fn default() -> Self {
    Self::new()
  }
}

impl<T: Send + 'static> Subscriber<T> for CancellingSubscriber<T> {
  fn on_subscribe(&self, subscription: Arc<dyn Subscription>) -> Result<(), StreamError> {
    subscription.cancel()
  }

  fn on_next(&self, _element: T) -> Result<(), StreamError> {
    Ok(())
  }

  fn on_error(&self, _error: StreamError) -> Result<(), StreamError> {
    Ok(())
  }

  fn on_complete(&self) -> Result<(), StreamError> {
    Ok(())
  }
}
