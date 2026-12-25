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

//! Pending user callback queued for `persist`, `persistAsync`, `defer`, or `deferAsync`
//! (`Eventsourced.scala:37-47`).

use alloc::boxed::Box;

use fraktor_actor_kernel::kernel::{actor::supervision::ActorError, message::Message};

use super::{CommandContext, PersistentActorBehavior};

pub(super) type PersistCallback<B> =
  Box<dyn FnOnce(&mut B, &mut CommandContext<'_, '_, B>, Message) -> Result<(), ActorError> + Send + 'static>;

/// Queued callback awaiting journal confirmation or loop-back (`Eventsourced.scala:37-47`).
pub(super) enum PendingHandlerInvocation<B: PersistentActorBehavior> {
  /// Forces the actor to stash incoming commands until handled (`persist`, `persistAll`, `defer`).
  Stashing { handler: PersistCallback<B> },
  /// Allows incoming commands to be processed concurrently (`persistAsync`, `persistAllAsync`, `deferAsync`).
  Async { handler: PersistCallback<B> },
}

impl<B: PersistentActorBehavior> PendingHandlerInvocation<B> {
  pub(super) const fn is_stashing(&self) -> bool {
    matches!(self, Self::Stashing { .. })
  }

  pub(super) fn into_handler(self) -> PersistCallback<B> {
    match self {
      | Self::Stashing { handler } | Self::Async { handler } => handler,
    }
  }
}
