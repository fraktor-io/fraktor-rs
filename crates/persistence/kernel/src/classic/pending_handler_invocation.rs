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

//! Pending callbacks for persistent events and deferred messages
//! (`Eventsourced.scala:38-51`).

use alloc::boxed::Box;

use fraktor_actor_kernel::kernel::{actor::supervision::ActorError, message::Message};

use super::{CommandContext, PersistentActorBehavior};

pub(super) type PersistCallback<B> =
  Box<dyn FnOnce(&mut B, &mut CommandContext<'_, '_, B>, Message) -> Result<(), ActorError> + Send + 'static>;

pub(super) type PersistAllCallback<B> =
  Box<dyn FnMut(&mut B, &mut CommandContext<'_, '_, B>, Message) -> Result<(), ActorError> + Send + 'static>;

enum HandlerSlot<B: PersistentActorBehavior> {
  Once(Option<PersistCallback<B>>),
  Shared(Option<PersistAllCallback<B>>),
}

pub(super) enum ActiveHandler<B: PersistentActorBehavior> {
  Once(PersistCallback<B>),
  Shared(PersistAllCallback<B>),
}

/// A batch keeps one handler at the front until every event has a journal response.
/// Nested defers must see this entry even during the final call (Eventsourced.scala:855-857).
pub(super) struct PendingHandlerInvocation<B: PersistentActorBehavior> {
  stashing: bool,
  remaining: usize,
  handler: HandlerSlot<B>,
}

impl<B: PersistentActorBehavior> PendingHandlerInvocation<B> {
  pub(super) const fn new_once(stashing: bool, handler: PersistCallback<B>) -> Self {
    Self { stashing, remaining: 1, handler: HandlerSlot::Once(Some(handler)) }
  }

  pub(super) fn new_shared(stashing: bool, count: usize, handler: PersistAllCallback<B>) -> Self {
    debug_assert!(count > 0);
    Self { stashing, remaining: count, handler: HandlerSlot::Shared(Some(handler)) }
  }

  pub(super) const fn is_stashing(&self) -> bool {
    self.stashing
  }

  pub(super) fn take_handler(&mut self) -> Option<ActiveHandler<B>> {
    match &mut self.handler {
      | HandlerSlot::Once(slot) => slot.take().map(ActiveHandler::Once),
      | HandlerSlot::Shared(slot) => slot.take().map(ActiveHandler::Shared),
    }
  }

  pub(super) fn restore_shared(&mut self, handler: PersistAllCallback<B>) {
    self.handler = HandlerSlot::Shared(Some(handler));
  }

  pub(super) const fn complete_one(&mut self) -> bool {
    self.remaining = self.remaining.saturating_sub(1);
    self.remaining == 0
  }
}
