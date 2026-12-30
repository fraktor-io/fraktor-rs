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

//! What becomes of the end of the publisher (`StreamLayout.scala:256-323`).

/// The answer to `onError` and `onComplete`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EndArrival {
  /// It waits for the subscriber, or for the return of its `onSubscribe`.
  Keep,
  /// The subscriber gets it.
  Forward,
  /// The subscriber gets it behind a subscription that does nothing, because it has none yet.
  ForwardUnsubscribed,
  /// The stream has ended already.
  Ignore,
}
