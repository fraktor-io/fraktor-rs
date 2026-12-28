// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Typed future returned by standalone [`AskPattern::ask`](super::AskPattern::ask).

use alloc::{boxed::Box, format, sync::Arc};
use core::{
  any,
  error::Error,
  fmt,
  future::Future,
  marker::PhantomData,
  pin::Pin,
  task::{Context, Poll},
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  message::Message,
  pattern::{AskError, AskFuture, ErrorMessage},
};

use crate::internal::adapter::{carried::CarriedMessage, carried::LentMessage};

/// The typed outcome of a standalone [`AskPattern::ask`](super::AskPattern::ask).
///
/// Mirrors the `Future[Res]` returned by `AskPattern.Askable.ask` (`AskPattern.scala:118-128`).
pub struct TypedAskFuture<Res> {
  ask: AskFuture,
  _response: PhantomData<fn() -> Res>,
}

impl<Res> TypedAskFuture<Res> {
  pub(crate) const fn new(ask: AskFuture) -> Self {
    Self { ask, _response: PhantomData }
  }

  /// Returns whether the ask has completed with a reply, a failure, or a timeout.
  pub fn is_completed(&self) -> bool {
    self.ask.is_completed()
  }
}

impl<Res: Clone + Send + 'static> TypedAskFuture<Res> {
  /// Waits up to `max` for the typed reply and returns it or the ask error.
  ///
  /// # Errors
  ///
  /// Returns [`AskError::WaitTimedOut`], [`AskError::AskTimedOut`], or [`AskError::Failed`].
  pub fn try_await_result(&self, max: Duration) -> Result<Res, AskError> {
    extract_reply(&self.ask.try_await_result(max)?)
  }

  /// Waits up to `max` for the typed reply and panics on timeout or failure.
  ///
  /// # Panics
  ///
  /// Panics if the wait or the ask expires or fails before a reply arrives.
  pub fn await_result(&self, max: Duration) -> Res {
    match self.try_await_result(max) {
      | Ok(reply) => reply,
      | Err(AskError::WaitTimedOut) => panic!("timeout ({max:?}) during typed ask while waiting for a reply"),
      | Err(error @ AskError::AskTimedOut(_)) => panic!("{error}"),
      | Err(AskError::Failed(cause)) => panic!("typed ask failed: {cause}"),
    }
  }
}

impl<Res: Clone + Send + 'static> Future for TypedAskFuture<Res> {
  type Output = Result<Res, AskError>;

  fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    Pin::new(&mut self.ask).poll(cx).map(|result| result.and_then(|message| extract_reply(&message)))
  }
}

impl<Res> fmt::Debug for TypedAskFuture<Res> {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.debug_struct("TypedAskFuture").field("completed", &self.is_completed()).finish()
  }
}

fn extract_reply<Res: Clone + Send + 'static>(message: &Message) -> Result<Res, AskError> {
  let typed =
    message.downcast_ref::<CarriedMessage<Res>>().and_then(|envelope| LentMessage::lend(envelope).message().cloned());
  typed.or_else(|| message.downcast_ref::<Res>().cloned()).ok_or_else(|| {
    let err: Box<dyn Error + Send + Sync> = Box::new(ErrorMessage::new(format!(
      "unexpected ask reply type: expected {}, got {}",
      any::type_name::<Res>(),
      message.payload_type_name()
    )));
    AskError::Failed(Arc::from(err))
  })
}
