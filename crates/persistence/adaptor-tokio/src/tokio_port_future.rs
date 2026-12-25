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

//! Future wrapper that enters a Tokio runtime handle on every poll and on drop.

use std::{
  future::Future,
  pin::Pin,
  task::{Context, Poll},
};

use tokio::runtime::Handle;

/// Wraps a future whose polling or dropping requires an active Tokio runtime context.
///
/// When a persistence plugin runs as an actor on an `ActorSystem` dispatcher thread that is not
/// itself a Tokio worker thread, wrapping the returned [`PortFuture`](fraktor_persistence_port::PortFuture)
/// in `TokioPortFuture` ensures the Tokio runtime is entered for every poll and during drop (#2587).
pub struct TokioPortFuture<F> {
  handle: Handle,
  future: Option<Pin<Box<F>>>,
}

impl<F: Future> TokioPortFuture<F> {
  /// Creates a new `TokioPortFuture` that enters `handle` whenever `future` is polled or dropped.
  #[must_use]
  pub fn new(handle: Handle, future: F) -> Self {
    Self { handle, future: Some(Box::pin(future)) }
  }
}

impl<F: Future> Future for TokioPortFuture<F> {
  type Output = F::Output;

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    let this = self.get_mut();
    let _entered = this.handle.enter();
    let future = this.future.as_mut().expect("TokioPortFuture polled after drop");
    future.as_mut().poll(cx)
  }
}

impl<F> Drop for TokioPortFuture<F> {
  fn drop(&mut self) {
    let _entered = self.handle.enter();
    self.future.take();
  }
}
