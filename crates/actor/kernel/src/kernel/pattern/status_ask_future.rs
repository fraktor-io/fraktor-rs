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

//! Waiting for the value of a classic status reply.

use core::any::Any;
use core::future::Future;
use core::pin::Pin;
use core::task::{Context, Poll};
#[cfg(feature = "blocking-api")]
use core::time::Duration;

use super::AskFuture;
use super::StatusAskError;
use super::StatusReply;
use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::message::Message;
use crate::kernel::timing::timeout::Timeout;

/// A deadline-bound classic ask that unwraps the recipient's status reply.
///
/// Awaiting it resolves as `try_await_result`
/// does, with no wait limit of its own: the ask's deadline still applies.
/// A [`StatusReply::ack`] resolves to a [`Message`] that holds a
/// [`StatusReplyAck`](super::StatusReplyAck).
#[derive(Debug)]
pub struct StatusAskFuture {
  ask: AskFuture,
}

impl StatusAskFuture {
  /// Waits for the reply up to the given limit and returns its success value or failure.
  ///
  /// The underlying ask tracks its own deadline separately from this wait.
  ///
  /// # Errors
  ///
  /// Returns [`StatusAskError::Ask`] when the ask fails or `max` elapses first,
  /// [`StatusAskError::Reply`] with the error of a failed status reply, and
  /// [`StatusAskError::UnexpectedReply`] when the reply is neither a
  /// `StatusReply<Message>` nor a [`StatusReply::ack`].
  #[cfg(feature = "blocking-api")]
  pub fn try_await_result(&self, max: Duration) -> Result<Message, StatusAskError> {
    status_result(self.ask.try_await_result(max).map_err(StatusAskError::Ask)?)
  }
}

impl Future for StatusAskFuture {
  type Output = Result<Message, StatusAskError>;

  fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    Pin::new(&mut self.ask).poll(cx).map(|reply| reply.map_err(StatusAskError::Ask).and_then(status_result))
  }
}

/// The success value or the failure of the status reply `reply`.
fn status_result(reply: Message) -> Result<Message, StatusAskError> {
  let status = StatusReply::from_message(&reply).ok_or(StatusAskError::UnexpectedReply)?;
  status.into_result().map_err(StatusAskError::Reply)
}

impl ActorRef {
  /// Sends a question using the classic ask path and expects a status reply.
  ///
  /// Mirrors `AskableActorRef.askWithStatus` (`AskSupport.scala:348-357`). The
  /// recipient answers with a `StatusReply<Message>`, the default form of
  /// [`StatusReply`], or with [`StatusReply::ack`], whose value arrives as a
  /// [`StatusReplyAck`](crate::kernel::pattern::StatusReplyAck) in a [`Message`].
  /// The JVM erases the type argument, so Pekko accepts every
  /// `StatusReply[T]` here; Rust keeps it, so a reply of any other `T`, such as
  /// `StatusReply<u32>`, is a [`StatusAskError::UnexpectedReply`].
  pub fn ask_with_status(&self, message: impl Any + Send + Sync, timeout: Timeout) -> StatusAskFuture {
    StatusAskFuture { ask: self.ask_with_timeout(message, timeout) }
  }

  /// Asks as [`ask_with_status`](Self::ask_with_status) does, on behalf of
  /// `sender`, whom each failure of the ask names.
  ///
  /// Mirrors `askWithStatus(actorRef, message, sender)` and
  /// `AskableActorRef.askWithStatus` with an implicit sender
  /// (`AskSupport.scala` L112-113, L348-357), which ask as
  /// [`ask_with_sender`](Self::ask_with_sender) does.
  pub fn ask_with_status_and_sender(
    &self,
    message: impl Any + Send + Sync,
    timeout: Timeout,
    sender: &ActorRef,
  ) -> StatusAskFuture {
    StatusAskFuture { ask: self.ask_with_sender(message, timeout, sender) }
  }
}
