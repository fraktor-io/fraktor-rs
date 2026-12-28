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

//! Command protocol handled by the customer repository actor.

use fraktor_actor_typed_kernel::actor_ref::ActorRef;

use super::{Customer, UpdateResult, WrappedUpdateResultPayload};

/// Commands accepted by [`super::customer_repository`].
///
/// External callers cannot forge [`Command::WrappedUpdateResult`]:
///
/// ```compile_fail,E0451
/// use fraktor_actor_typed_kernel::actor_ref::ActorRef;
/// use fraktor_examples::typed_pipe_to_self::{
///   Command, UpdateResult, WrappedUpdateResultPayload,
/// };
///
/// fn forge(reply_to: ActorRef<UpdateResult>) -> Command {
///   Command::WrappedUpdateResult(WrappedUpdateResultPayload {
///     result: UpdateResult::UpdateSuccess("123".to_owned()),
///     reply_to,
///   })
/// }
/// ```
pub enum Command {
  /// Requests an asynchronous update of `value`, sending the outcome to `reply_to`.
  Update {
    /// Customer record to persist.
    value: Customer,
    /// Requester notified with the [`UpdateResult`].
    reply_to: ActorRef<UpdateResult>,
  },
  /// Internal self-message produced by `ActorContext::pipe_to_self` once the future settles.
  WrappedUpdateResult(WrappedUpdateResultPayload),
}
