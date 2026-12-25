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

//! `TestSink` factory producing a `Sink` materialized to `Arc<TestSubscriber<T>>`
//! (`TestSink.scala`).

use fraktor_stream_kernel::kernel::{boundary::Subscriber, dsl::Sink, sync::Arc};

use super::TestSubscriber;

/// Factory for `Sink` probes (`org.apache.pekko.stream.testkit.scaladsl.TestSink`).
pub struct TestSink;

impl TestSink {
  /// Creates a `Sink` that attaches a [`TestSubscriber::probe`] and materializes it.
  #[must_use]
  pub fn probe<T: Send + 'static>() -> Sink<T, Arc<TestSubscriber<T>>> {
    Sink::from_subscriber_factory(|| {
      let probe = TestSubscriber::probe();
      let subscriber: Arc<dyn Subscriber<T>> = probe.clone();
      (subscriber, probe)
    })
  }
}
