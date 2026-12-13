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

//! Signals recorded by [`TestSubscriber`](super::TestSubscriber) (`stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala`).

use fraktor_stream_kernel::kernel::{boundary::Subscription, error::StreamError, sync::Arc};

/// Reactive Streams signals observed by a [`TestSubscriber`](super::TestSubscriber).
pub enum SubscriberEvent<T> {
  /// `onSubscribe(subscription)`.
  OnSubscribe(Arc<dyn Subscription>),
  /// `onNext(element)`.
  OnNext(T),
  /// `onComplete()`.
  OnComplete,
  /// `onError(error)`.
  OnError(StreamError),
}
