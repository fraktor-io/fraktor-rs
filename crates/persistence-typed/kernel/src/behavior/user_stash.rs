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

//! Per-actor user commands and the unfinished part of the current unstash.

use alloc::sync::Arc;
use core::sync::atomic::{AtomicUsize, Ordering};

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_typed_kernel::{behavior::Behavior, context::ActorContext, stash::StashBuffer};

/// The effector's deferred turns belong to one incarnation. This count and the commands
/// live outside journal supervision and are released together when the actor stops.
pub(crate) struct UserStash<M: 'static> {
  pub(crate) buffer: StashBuffer<M>,
  remaining: AtomicUsize,
}

impl<M: 'static> UserStash<M> {
  pub(crate) fn new(capacity: usize) -> Self {
    Self { buffer: StashBuffer::new(capacity), remaining: AtomicUsize::new(0) }
  }

  pub(crate) fn is_draining(&self) -> bool {
    self.remaining.load(Ordering::Relaxed) != 0
  }

  pub(crate) fn clear(&self) {
    self.remaining.store(0, Ordering::Relaxed);
    self.buffer.clear();
  }
}

impl<M: Clone + Send + 'static> UserStash<M> {
  pub(crate) fn start(
    self: &Arc<Self>,
    ctx: &mut dyn ActorContext<M>,
    next: Behavior<M>,
  ) -> Result<Behavior<M>, ActorError> {
    self.remaining.store(self.buffer.size(), Ordering::Relaxed);
    self.resume(ctx, next)
  }

  pub(crate) fn resume(
    self: &Arc<Self>,
    ctx: &mut dyn ActorContext<M>,
    next: Behavior<M>,
  ) -> Result<Behavior<M>, ActorError> {
    let count = self.remaining.load(Ordering::Relaxed);
    if count == 0 {
      return Ok(next);
    }
    let stash = Arc::clone(self);
    // Only the actor accesses the counter. Charge each removal before the handler can
    // re-stash it or start a failing write (StashManagement.scala:77-97,157-163).
    self.buffer.try_unstash(ctx, next, count, move |command| {
      stash.remaining.fetch_sub(1, Ordering::Relaxed);
      command
    })
  }
}
