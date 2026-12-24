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

//! Mirrors Pekko's `org.apache.pekko.pattern.PipeToSupport` for Rust futures.

use core::any::Any;
use core::error::Error;
use core::future::Future;

use super::detached::DetachedFuture;
use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::scheduler::TaskExecutor;
use crate::kernel::actor::{actor_selection::ActorSelection, Status};
use crate::kernel::message::Message;
use crate::kernel::sync::Arc;

/// Runs `future` to its end on `dispatcher`, which then sends its value or a
/// [`Status::failure`] to `recipient`.
///
/// `dispatcher` is the `ExecutionContext` of Pekko's `pipeTo`
/// (`PipeToSupport.scala:30-36, 99`), such as [`ActorContext::dispatcher`]. An actor may
/// name another one, so that the result does not wait behind the actor
/// (`SplitBrainResolver.scala:379-388`). The caller polls the future once, and
/// [`DetachedFuture`] says how it goes on. A panic of the future arrives as a failure. A
/// `dispatcher` that refuses the send reports that, and nothing arrives.
///
/// Pekko's `pipeTo` also returns the future (`:31-36`). Here the value moves into the
/// message, so nothing is returned.
///
/// Pass `recipient.no_sender()` as `sender` when there is no reply address.
///
/// [`ActorContext::dispatcher`]: crate::kernel::actor::ActorContext::dispatcher
pub fn pipe_to<T, E>(
  future: impl Future<Output = Result<T, E>> + Send + 'static,
  recipient: &ActorRef,
  sender: ActorRef,
  dispatcher: Arc<dyn TaskExecutor>,
) where
  T: Any + Send + Sync,
  E: Error + Send + Sync + 'static,
{
  let recipient = recipient.clone();
  pipe(future, dispatcher, move |message| recipient.send_message(message, sender));
}

/// Does what [`pipe_to`] does, for a selection.
///
/// The selection resolves when the result is ready. Pass [`ActorRef::no_sender`] of a
/// reference in the same system as `sender` when there is no reply address.
pub fn pipe_to_selection<T, E>(
  future: impl Future<Output = Result<T, E>> + Send + 'static,
  recipient: &ActorSelection,
  sender: ActorRef,
  dispatcher: Arc<dyn TaskExecutor>,
) where
  T: Any + Send + Sync,
  E: Error + Send + Sync + 'static,
{
  let recipient = recipient.clone();
  pipe(future, dispatcher, move |message| recipient.send_message(message, sender));
}

fn pipe<T, E>(
  future: impl Future<Output = Result<T, E>> + Send + 'static,
  dispatcher: Arc<dyn TaskExecutor>,
  send: impl FnOnce(Message) + Send + 'static,
) where
  T: Any + Send + Sync,
  E: Error + Send + Sync + 'static,
{
  let piped = move |outcome| {
    send(match outcome {
      | Ok(Ok(value)) => Message::new(value),
      | Ok(Err(cause)) => Message::new(Status::failure(cause)),
      | Err(failure) => Message::new(Status::failed_with(failure)),
    });
  };
  DetachedFuture::start(future, Arc::clone(&dispatcher)).on_complete(piped, dispatcher);
}
