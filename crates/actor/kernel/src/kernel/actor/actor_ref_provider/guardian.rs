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

//! The built-in guardian actor for `/` and `/user`
//! (`LocalActorRefProvider.Guardian`, `ActorRefProvider.scala:322-335`).

use super::StopChild;
use crate::kernel::actor::supervision::{ActorError, FailureCause, SupervisorStrategy};
use crate::kernel::actor::{Actor, ActorContext, Terminated};
use crate::kernel::message::Message;
use crate::kernel::sync::{Arc, LockCell};

/// Built-in guardian actor running at `/` and (when no custom guardian is
/// supplied) at `/user`.
///
/// Mirrors `LocalActorRefProvider.Guardian` (`ActorRefProvider.scala:322-335`):
/// - `Terminated` stops the guardian itself (`:327`).
/// - `StopChild(child)` stops that child (`:328`).
/// - Every other message is unhandled (`:329`).
/// - `pre_restart` is empty so a restarted guardian keeps its children (`:332`).
pub(crate) struct Guardian {
  strategy: Arc<LockCell<SupervisorStrategy>>,
}

impl Guardian {
  /// Creates a guardian whose supervisor strategy is read from `strategy`.
  pub(crate) fn new(strategy: Arc<LockCell<SupervisorStrategy>>) -> Self {
    Self { strategy }
  }
}

impl Actor for Guardian {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<Terminated>() {
      let self_ref = context.self_ref();
      context.stop(&self_ref);
    } else if let Some(stop_child) = message.downcast_ref::<StopChild>() {
      context.stop(&stop_child.child);
    } else {
      context.unhandled(message);
    }
    Ok(())
  }

  fn pre_restart(
    &mut self,
    _context: &mut ActorContext<'_>,
    _reason: &FailureCause,
    _message: Option<&Message>,
  ) -> Result<(), ActorError> {
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    self.strategy.with(|strategy| strategy.clone())
  }
}
