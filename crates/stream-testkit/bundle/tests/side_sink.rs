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

//! A side sink that keeps what it gets, for the `alsoTo` and `wireTap` cases of the context specs.

use std::{
  sync::{Arc, Mutex},
  thread::sleep,
  time::{Duration, Instant},
};

use fraktor_stream_kernel::kernel::{
  dsl::{Flow, Sink},
  operators::sink::SinkCompletion,
  traversal::Keep,
};

use super::stream_test_kit_spec::dilated;

/// The `ConcurrentLinkedQueue` that the side sink of a case fills.
pub(crate) struct SideSink<T>(Arc<Mutex<Vec<T>>>);

impl<T: Clone + Send + 'static> SideSink<T> {
  pub(crate) fn new() -> Self {
    Self(Arc::new(Mutex::new(Vec::new())))
  }

  /// `Sink.foreach(element => received.add(element))` (`Sink.scala:343-344`).
  pub(crate) fn sink(&self) -> Sink<T, SinkCompletion> {
    let received = self.0.clone();
    Flow::from_function(move |element| received.lock().expect("received").push(element))
      .to_mat(Sink::ignore(), Keep::right)
  }

  /// `awaitAssert(..., 10.seconds)`: the side sink may still get elements after the main one is complete.
  pub(crate) fn await_received(&self, expected: impl Fn(&[T]) -> bool) -> Vec<T> {
    let deadline = Instant::now() + dilated(Duration::from_secs(10));
    loop {
      let received = self.0.lock().expect("received").clone();
      if expected(&received) || Instant::now() >= deadline {
        return received;
      }
      sleep(dilated(Duration::from_millis(10)));
    }
  }
}
