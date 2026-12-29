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

//! A future that completes asynchronously on its first wake (`Future { body }` on a dispatcher).

use std::{
  future::Future,
  pin::Pin,
  task::{Context, Poll},
};

use fraktor_stream_kernel::kernel::error::StreamError;

/// Completes with its outcome only after it has woken its task once.
///
/// `Future { body }` runs `body` on the dispatcher, so the stage sees it as not yet completed
/// and learns the outcome through `onComplete`. Here the first poll answers `Pending` and wakes
/// the task, so the outcome arrives through the stage's async callback, deterministically.
pub struct DispatchedFuture<T> {
  outcome: Option<Result<T, StreamError>>,
  woken: bool,
}

impl<T> DispatchedFuture<T> {
  /// A future that completes with `element`.
  #[must_use]
  pub const fn successful(element: T) -> Self {
    Self { outcome: Some(Ok(element)), woken: false }
  }

  /// A future that fails with `error`.
  #[must_use]
  pub const fn failed(error: StreamError) -> Self {
    Self { outcome: Some(Err(error)), woken: false }
  }

  /// A future of `outcome`.
  #[must_use]
  pub const fn of(outcome: Result<T, StreamError>) -> Self {
    Self { outcome: Some(outcome), woken: false }
  }
}

impl<T: Unpin> Future for DispatchedFuture<T> {
  type Output = Result<T, StreamError>;

  fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    if !self.woken {
      self.woken = true;
      cx.waker().wake_by_ref();
      return Poll::Pending;
    }
    match self.outcome.take() {
      | Some(outcome) => Poll::Ready(outcome),
      | None => Poll::Pending,
    }
  }
}
