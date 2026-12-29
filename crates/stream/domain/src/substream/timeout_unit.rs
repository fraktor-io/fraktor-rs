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

//! Unit in which a subscription timeout is written.

/// Unit of a [`TimeoutLength`](super::TimeoutLength), the ones a `java.util.concurrent.TimeUnit` has below a second.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TimeoutUnit {
  /// `TimeUnit.MILLISECONDS`, in which Pekko reads the subscription timeout.
  Milliseconds,
  /// `TimeUnit.MICROSECONDS`.
  Microseconds,
  /// `TimeUnit.NANOSECONDS`.
  Nanoseconds,
}
