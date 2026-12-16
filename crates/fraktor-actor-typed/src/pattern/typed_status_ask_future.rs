// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2020-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Typed future returned by standalone [`AskPattern::ask_with_status`](super::AskPattern::ask_with_status).

use core::{
  fmt,
  future::Future,
  pin::Pin,
  task::{Context, Poll},
  time::Duration,
};

use fraktor_actor_kernel::kernel::pattern::StatusAskError;

use crate::pattern::{StatusReply, TypedAskFuture};

/// The typed outcome of a standalone [`AskPattern::ask_with_status`](super::AskPattern::ask_with_status).
///
/// Mirrors `AskPattern.Askable.askWithStatus` (`AskPattern.scala:136-138`).
pub struct TypedStatusAskFuture<Res> {
  ask: TypedAskFuture<StatusReply<Res>>,
}

impl<Res> TypedStatusAskFuture<Res> {
  pub(crate) const fn new(ask: TypedAskFuture<StatusReply<Res>>) -> Self {
    Self { ask }
  }

  /// Returns whether the ask has completed with a status reply, a failure, or a timeout.
  pub fn is_completed(&self) -> bool {
    self.ask.is_completed()
  }
}

impl<Res: Clone + Send + 'static> TypedStatusAskFuture<Res> {
  /// Waits up to `max` for the status reply and returns its unwrapped value or error.
  ///
  /// # Errors
  ///
  /// Returns [`StatusAskError::Reply`] on an error [`StatusReply`], or [`StatusAskError::Ask`] on timeout/failure.
  pub fn try_await_result(&self, max: Duration) -> Result<Res, StatusAskError> {
    let reply = self.ask.try_await_result(max).map_err(StatusAskError::Ask)?;
    reply.into_result().map_err(StatusAskError::Reply)
  }

  /// Waits up to `max` for the status reply and panics on timeout or failure.
  ///
  /// # Panics
  ///
  /// Panics if the wait or the ask expires or fails before a successful reply arrives.
  pub fn await_result(&self, max: Duration) -> Res {
    match self.try_await_result(max) {
      | Ok(reply) => reply,
      | Err(error) => panic!("typed ask_with_status failed: {error}"),
    }
  }
}

impl<Res: Clone + Send + 'static> Future for TypedStatusAskFuture<Res> {
  type Output = Result<Res, StatusAskError>;

  fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    Pin::new(&mut self.ask)
      .poll(cx)
      .map(|res| res.map_err(StatusAskError::Ask).and_then(|reply| reply.into_result().map_err(StatusAskError::Reply)))
  }
}

impl<Res> fmt::Debug for TypedStatusAskFuture<Res> {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.debug_struct("TypedStatusAskFuture").field("completed", &self.is_completed()).finish()
  }
}
