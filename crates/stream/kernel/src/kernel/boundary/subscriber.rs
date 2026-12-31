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

//! Internal Reactive Streams `Subscriber` trait for stream island boundaries.

use super::Subscription;
use crate::kernel::{error::StreamError, sync::Arc};

/// Downstream consumer receiving signals from a [`Publisher`](super::Publisher).
pub trait Subscriber<T>: Send + Sync {
  /// Called once when the subscription is established.
  ///
  /// # Errors
  /// Returns a stream error if the subscriber cannot accept the subscription.
  fn on_subscribe(&self, subscription: Arc<dyn Subscription>) -> Result<(), StreamError>;

  /// Called when the next element is emitted in response to demand.
  ///
  /// # Errors
  /// Returns a stream error if the subscriber fails to process the element.
  fn on_next(&self, element: T) -> Result<(), StreamError>;

  /// Called once on terminal stream failure.
  ///
  /// # Errors
  /// Returns a stream error if handling the failure itself fails.
  fn on_error(&self, error: StreamError) -> Result<(), StreamError>;

  /// Called once on normal stream completion.
  ///
  /// # Errors
  /// Returns a stream error if the subscriber fails to handle completion.
  fn on_complete(&self) -> Result<(), StreamError>;
}

/// Gives the last signal to `subscriber` and lets it go. Its destructor is no failure of the signal, because the JVM
/// has none, so whoever signals goes on with the rest of the release.
pub(super) fn signal_and_release<T>(
  subscriber: Option<Arc<dyn Subscriber<T>>>,
  signal: impl FnOnce(&dyn Subscriber<T>) -> Result<(), StreamError>,
) -> Result<(), StreamError> {
  let Some(subscriber) = subscriber else {
    return Ok(());
  };
  let told = StreamError::catching(|| signal(subscriber.as_ref())).flatten();
  StreamError::run_cleanup(move || subscriber);
  told
}

/// Cancels `subscription` and lets it go. Its destructor is no failure of the cancellation either.
pub(super) fn cancel_and_release(subscription: Option<Arc<dyn Subscription>>) -> Result<(), StreamError> {
  let Some(subscription) = subscription else {
    return Ok(());
  };
  let cancelled = StreamError::catching(|| subscription.cancel()).flatten();
  StreamError::run_cleanup(move || subscription);
  cancelled
}
