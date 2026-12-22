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

//! The join handle returned by [`HostTaskSpawner`](crate::HostTaskSpawner).

use std::{
  convert::Infallible,
  future::Future,
  pin::Pin,
  task::{Context, Poll},
};

/// The join of [`HostTaskSpawner`](crate::HostTaskSpawner).
pub enum HostTaskJoin<T> {
  /// Work that already ran; `yielded` records the one yield to the host.
  Done {
    /// Output produced by the completed blocking closure, taken on completion.
    output: Option<T>,
    /// Whether this join has already yielded once to the host event loop.
    yielded: bool,
  },
  /// A spawned task. It runs while its join is polled, so whoever polls the
  /// join (the [`Driver`](crate::Driver)) drives it.
  Task(Pin<Box<dyn Future<Output = T> + Send>>),
}

impl<T> Unpin for HostTaskJoin<T> {}

impl<T> Future for HostTaskJoin<T> {
  type Output = Result<T, Infallible>;

  fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
    match self.get_mut() {
      | Self::Task(task) => task.as_mut().poll(context).map(Ok),
      | Self::Done { yielded, .. } if !*yielded => {
        *yielded = true;
        context.waker().wake_by_ref();
        Poll::Pending
      },
      | Self::Done { output, .. } => Poll::Ready(Ok(output.take().expect("a join completes once"))),
    }
  }
}
