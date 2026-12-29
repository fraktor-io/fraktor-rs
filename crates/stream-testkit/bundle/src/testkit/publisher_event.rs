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

//! Signals recorded by [`TestPublisher`](super::TestPublisher) (`stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala`).

/// Reactive Streams upstream signals observed by a [`TestPublisher`](super::TestPublisher).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PublisherEvent {
  /// Downstream subscribed to the publisher.
  Subscribe,
  /// Downstream requested `n` elements.
  RequestMore(i64),
  /// Downstream cancelled its subscription.
  CancelSubscription,
}
