// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Backoff supervisor that restarts a child after it stops.

use crate::kernel::actor::supervision::{ActorError, SupervisorStrategy};
use crate::kernel::actor::{Actor, ActorContext, Terminated};
use crate::kernel::message::Message;
use crate::kernel::pattern::backoff::BackoffCore;
use crate::kernel::sync::Arc;

pub(crate) type FinalStopPredicate = dyn Fn(&Message) -> bool + Send + Sync;

/// Mirrors `org.apache.pekko.pattern.internal.BackoffOnStopSupervisor`.
pub(crate) struct BackoffOnStopSupervisor {
  core: BackoffCore,
  strategy: SupervisorStrategy,
  final_stop_message: Option<Arc<FinalStopPredicate>>,
}

impl BackoffOnStopSupervisor {
  pub(crate) fn new(
    core: BackoffCore,
    strategy: SupervisorStrategy,
    final_stop_message: Option<Arc<FinalStopPredicate>>,
  ) -> Self {
    Self { core, strategy, final_stop_message }
  }

  /// Returns whether `terminated` was the child's.
  fn handle_terminated(&mut self, context: &mut ActorContext<'_>, terminated: &Terminated) -> Result<bool, ActorError> {
    if self.core.child() != Some(terminated.target()) {
      return Ok(false);
    }
    self.core.clear_child();
    if self.core.final_stop_message_received() {
      let self_ref = context.self_ref();
      context.stop(&self_ref);
      return Ok(true);
    }

    let max_nr_of_retries = self.strategy.max_nr_of_retries();
    let next_restart_count = self.core.restart_count().saturating_add(1);
    let within_limit = max_nr_of_retries.is_none_or(|max| next_restart_count <= max);
    if within_limit {
      self.core.schedule_start_child(context)?;
      self.core.set_restart_count(next_restart_count);
    } else {
      let self_ref = context.self_ref();
      context.stop(&self_ref);
    }
    Ok(true)
  }

  fn handle_message_to_child(&mut self, context: &mut ActorContext<'_>, message: Message) {
    if let Some(child) = self.core.child().cloned() {
      let is_final = !self.core.final_stop_message_received()
        && self.final_stop_message.as_ref().is_some_and(|predicate| predicate(&message));
      child.forward(message, context);
      if is_final {
        self.core.mark_final_stop_message_received();
      }
      return;
    }

    if self.final_stop_message.as_ref().is_some_and(|predicate| predicate(&message)) {
      let self_ref = context.self_ref();
      context.stop(&self_ref);
      return;
    }

    self.core.handle_stopped_message(context, message);
  }
}

impl Actor for BackoffOnStopSupervisor {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.core.start_child(context);
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    self.strategy.clone()
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(terminated) = message.downcast_ref::<Terminated>() {
      if self.handle_terminated(context, terminated)? {
        return Ok(());
      }
    }

    if let Some(remaining) = self.core.handle_backoff(context, message)? {
      self.handle_message_to_child(context, remaining);
    }
    Ok(())
  }
}
