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

//! Internal Reactive Streams `Publisher` trait for stream island boundaries.

use super::Subscriber;
use crate::kernel::{error::StreamError, sync::Arc};

/// Upstream producer that accepts a [`Subscriber`] across an island boundary.
pub trait Publisher<T>: Send + Sync {
  /// Subscribes `subscriber` to this publisher.
  ///
  /// # Errors
  /// Returns a stream error if attaching the subscriber fails.
  fn subscribe(&self, subscriber: Arc<dyn Subscriber<T>>) -> Result<(), StreamError>;
}
