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

use super::PipeableFuture;
use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_selection::ActorSelection;
use crate::kernel::actor::scheduler::TaskExecutor;
use crate::kernel::sync::Arc;

/// Runs `future` to its end on `dispatcher`, and returns it as one whose result can be
/// sent to recipients.
///
/// Mirrors the implicit conversion `pipe` (`PipeToSupport.scala:99-100`), for calls such as
/// `pipe(future, dispatcher).to(&recipient, sender)`. The caller polls the future once, and
/// [`DetachedFuture`](super::detached::DetachedFuture) says how it goes on. A panic of the
/// future is its failure.
pub fn pipe<T, E>(
  future: impl Future<Output = Result<T, E>> + Send + 'static,
  dispatcher: Arc<dyn TaskExecutor>,
) -> PipeableFuture<T>
where
  T: Any + Send + Sync,
  E: Error + Send + Sync + 'static,
{
  PipeableFuture::start(future, dispatcher)
}

/// Runs `future` to its end on `dispatcher`, which then sends its value or a
/// [`Status::failure`](crate::kernel::actor::Status::failure) to `recipient`.
///
/// `dispatcher` is the `ExecutionContext` of Pekko's `pipeTo`
/// (`PipeToSupport.scala:30-36, 99`), such as [`ActorContext::dispatcher`]. An actor may
/// name another one, so that the result does not wait behind the actor
/// (`SplitBrainResolver.scala:379-388`). The caller polls the future once, and
/// [`DetachedFuture`](super::detached::DetachedFuture) says how it goes on. A panic of the
/// future arrives as a failure. A `dispatcher` that refuses the send reports that, and
/// nothing arrives.
///
/// Returns the future with the same result, for the next recipient or for whoever waits
/// for it, as Pekko's `pipeTo` does. See [`PipeableFuture::pipe_to`]. It need not be kept.
///
/// Pass `recipient.no_sender()` as `sender` when there is no reply address.
///
/// [`ActorContext::dispatcher`]: crate::kernel::actor::ActorContext::dispatcher
pub fn pipe_to<T, E>(
  future: impl Future<Output = Result<T, E>> + Send + 'static,
  recipient: &ActorRef,
  sender: ActorRef,
  dispatcher: Arc<dyn TaskExecutor>,
) -> PipeableFuture<T>
where
  T: Any + Send + Sync,
  E: Error + Send + Sync + 'static,
{
  pipe(future, dispatcher).pipe_to(recipient, sender)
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
) -> PipeableFuture<T>
where
  T: Any + Send + Sync,
  E: Error + Send + Sync + 'static,
{
  pipe(future, dispatcher).pipe_to_selection(recipient, sender)
}
