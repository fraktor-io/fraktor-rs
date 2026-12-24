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

//! The future a `mapAsync` function returns, boxed for the stage, and the calls into user code that
//! make and poll it.

use alloc::boxed::Box;
use core::{
  future::Future,
  pin::Pin,
  task::{Context, Poll, Waker},
};

use crate::kernel::error::StreamError;

/// A pinned future of a stage element or its failure (`Future[Out]`).
pub type StageFuture<Out> = Pin<Box<dyn Future<Output = Result<Out, StreamError>> + Send>>;

/// Calls the user function `f` once, giving its panic back as a failure of `f` itself
/// (`catch { case NonFatal(ex) => ... }`, `Ops.scala:1445-1450` and `:1585-1589`).
pub(super) fn call_user<R>(f: impl FnOnce() -> Result<R, StreamError>) -> Result<R, StreamError> {
  StreamError::catching(f).unwrap_or_else(Err)
}

/// Polls `future` once, giving its panic back as the failure it completes with.
///
/// A Scala future whose body throws is a failed future. The caller drops a future that is ready, so
/// one that panicked is never polled again.
pub(super) fn poll_user<Out>(future: &mut StageFuture<Out>, waker: &Waker) -> Poll<Result<Out, StreamError>> {
  StreamError::catching(|| future.as_mut().poll(&mut Context::from_waker(waker)))
    .unwrap_or_else(|panic| Poll::Ready(Err(panic)))
}
