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
//! (`Eventsourced.scala:38-51`).

use alloc::boxed::Box;

use fraktor_actor_kernel::kernel::{actor::supervision::ActorError, message::Message};

use super::{CommandContext, PersistentActorBehavior};

pub(super) type PersistCallback<B> =
  Box<dyn FnOnce(&mut B, &mut CommandContext<'_, '_, B>, Message) -> Result<(), ActorError> + Send + 'static>;

/// Queued callback awaiting journal confirmation or loop-back (`Eventsourced.scala:38-51`).
///
/// The invocation stays at the front of the queue while its handler runs, as `peekApplyHandler`
/// peeks and `onWriteMessageComplete` pops (`Eventsourced.scala:855-857,962,980`). Only the handler
/// is taken out to be called.
pub(super) struct PendingHandlerInvocation<B: PersistentActorBehavior> {
  stashing: bool,
  handler: Option<PersistCallback<B>>,
}

impl<B: PersistentActorBehavior> PendingHandlerInvocation<B> {
  /// `stashing` forces the actor to stash commands until handled (`persist`, `persistAll`,
  /// `defer`); otherwise it handles them meanwhile (`persistAsync`, `persistAllAsync`, `deferAsync`).
  pub(super) const fn new(stashing: bool, handler: PersistCallback<B>) -> Self {
    Self { stashing, handler: Some(handler) }
  }

  pub(super) const fn is_stashing(&self) -> bool {
    self.stashing
  }

  pub(super) const fn take_handler(&mut self) -> Option<PersistCallback<B>> {
    self.handler.take()
  }
}
