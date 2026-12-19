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

use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::{actor_selection::ActorSelection, Status};
use crate::kernel::message::Message;

/// Awaits `future` and sends its value or a [`Status::failure`] to `recipient`.
///
/// Pass the system's dead letters as `sender` when there is no reply address.
/// This future completes once the send returns.
pub async fn pipe_to<T, E>(future: impl Future<Output = Result<T, E>>, recipient: &ActorRef, sender: ActorRef)
where
  T: Any + Send + Sync,
  E: Error + Send + Sync + 'static,
{
  recipient.send_message(pipe_message(future.await), sender);
}

/// Awaits `future` and sends its value or a [`Status::failure`] to a selection.
///
/// The selection resolves when the result is ready. Pass the system's dead
/// letters as `sender` when there is no reply address.
pub async fn pipe_to_selection<T, E>(
  future: impl Future<Output = Result<T, E>>,
  recipient: &ActorSelection,
  sender: ActorRef,
) where
  T: Any + Send + Sync,
  E: Error + Send + Sync + 'static,
{
  recipient.send_message(pipe_message(future.await), sender);
}

fn pipe_message<T, E>(result: Result<T, E>) -> Message
where
  T: Any + Send + Sync,
  E: Error + Send + Sync + 'static,
{
  match result {
    | Ok(value) => Message::new(value),
    | Err(cause) => Message::new(Status::failure(cause)),
  }
}
