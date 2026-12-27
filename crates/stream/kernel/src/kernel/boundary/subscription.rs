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

//! Internal Reactive Streams `Subscription` trait for stream island boundaries.

use crate::kernel::error::StreamError;

/// Subscription handle given to a [`Subscriber`](super::Subscriber) via `on_subscribe`.
pub trait Subscription: Send + Sync {
  /// Requests `n` additional elements from upstream (`n >= 1`; `n < 1` violates rule 3.9).
  ///
  /// # Errors
  /// Returns a stream error if the publisher cannot process the demand.
  fn request(&self, n: i64) -> Result<(), StreamError>;

  /// Cancels the subscription so upstream stops emitting elements.
  ///
  /// # Errors
  /// Returns a stream error if the publisher fails to cancel the subscription.
  fn cancel(&self) -> Result<(), StreamError>;
}
