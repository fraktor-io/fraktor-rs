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

//! The future that `graceful_stop` completes.

use core::fmt;
use core::future::Future;
use core::pin::Pin;
use core::task::{Context, Poll};
#[cfg(feature = "blocking-api")]
use core::time::Duration;

use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::Terminated;
use crate::kernel::message::Message;
use crate::kernel::pattern::{AskError, AskFailure, AskHandle};

/// Whether the target of a `graceful_stop` stopped, readable from the thread
/// that waits for it or from the task that `.await`s it.
///
/// Mirrors the `Future[Boolean]` of `org.apache.pekko.pattern.gracefulStop`:
/// it completes with `true` once the target's `Terminated` arrives, with
/// `false` when anything else reaches the temporary watcher, and with
/// [`AskError::AskTimedOut`], which carries Pekko's `AskTimeoutException`, when the target
/// does not stop within the timeout.
///
/// Awaiting it wakes the task once the stop settles, with no thread blocked
/// for it, as awaiting an [`AskFuture`](crate::kernel::pattern::AskFuture)
/// does. Awaiting drives no actor system, and dropping the future does not
/// cancel the stop.
pub struct GracefulStopFuture {
  handle: AskHandle,
  target: ActorRef,
}

impl GracefulStopFuture {
  pub(crate) const fn new(handle: AskHandle, target: ActorRef) -> Self {
    Self { handle, target }
  }

  /// Returns whether the stop has completed with a result, a failure, or a
  /// timeout.
  pub fn is_completed(&self) -> bool {
    self.handle.is_completed()
  }

  /// Waits for the stop using `max` as the waiting limit.
  ///
  /// # Panics
  ///
  /// Panics if the wait or the stop's own timeout expires first, or if the
  /// stop failed.
  #[cfg(feature = "blocking-api")]
  pub fn await_result(&self, max: Duration) -> bool {
    match self.try_await_result(max) {
      | Ok(stopped) => stopped,
      | Err(AskError::WaitTimedOut) => panic!("timeout ({max:?}) while waiting for the target to stop"),
      | Err(AskError::AskTimedOut(cause)) => {
        panic!("the target did not stop within the graceful stop's timeout: {cause}")
      },
      | Err(AskError::Failed(cause)) => panic!("graceful stop failed: {cause}"),
    }
  }

  /// Waits for the stop and distinguishes the stop's own timeout from the
  /// wait limit.
  ///
  /// # Errors
  ///
  /// Returns [`AskError::WaitTimedOut`] when this wait's limit passes first,
  /// [`AskError::AskTimedOut`] when the target did not stop within the
  /// timeout given to `graceful_stop`, and [`AskError::Failed`] when the
  /// temporary watcher completed with a failure.
  #[cfg(feature = "blocking-api")]
  pub fn try_await_result(&self, max: Duration) -> Result<bool, AskError> {
    match self.handle.try_await_result(max) {
      #[cfg(feature = "blocking-api")]
      | Err(AskFailure::WaitTimedOut) => Err(AskError::WaitTimedOut),
      | settled => stopped(&self.target, settled),
    }
  }
}

/// Maps the watcher's final outcome to the stop's result, as the `transform`
/// of `GracefulStopSupport.scala:65-68` does: the target's own `Terminated`
/// is `true`, any other message is `false`, and a failure stays a failure.
pub(crate) fn stopped(target: &ActorRef, outcome: Result<Message, AskFailure>) -> Result<bool, AskError> {
  match outcome {
    | Ok(message) => {
      Ok(message.downcast_ref::<Terminated>().is_some_and(|terminated| terminated.target().path() == target.path()))
    },
    | Err(AskFailure::AskTimedOut(cause)) => Err(AskError::AskTimedOut(cause)),
    #[cfg(feature = "blocking-api")]
    | Err(AskFailure::WaitTimedOut) => Err(AskError::WaitTimedOut),
    | Err(AskFailure::Failed(cause)) => Err(AskError::Failed(cause)),
  }
}

impl Future for GracefulStopFuture {
  type Output = Result<bool, AskError>;

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    self.handle.poll_result(cx.waker()).map(|settled| stopped(&self.target, settled))
  }
}

impl Drop for GracefulStopFuture {
  fn drop(&mut self) {
    self.handle.release_awaiter();
  }
}

impl fmt::Debug for GracefulStopFuture {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.debug_struct("GracefulStopFuture").field("completed", &self.is_completed()).finish()
  }
}
