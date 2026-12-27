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

//! Inert subscription passed to rejected subscribers (`ReactiveStreamsCompliance.scala`).

use super::Subscription;
use crate::kernel::error::StreamError;

/// No-op [`Subscription`] handed to rejected subscribers before `on_error` (Reactive Streams rule
/// 1.9).
pub struct NoopSubscription;

impl Subscription for NoopSubscription {
  fn request(&self, _n: i64) -> Result<(), StreamError> {
    Ok(())
  }

  fn cancel(&self) -> Result<(), StreamError> {
    Ok(())
  }
}
