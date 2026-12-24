// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Backoff supervisor that translates child restarts into delayed stop-and-start.

use crate::kernel::actor::supervision::{ActorError, Directive, RestartLimit, RestartWindow, SupervisorStrategy};
use crate::kernel::actor::{Actor, ActorContext, Terminated};
use crate::kernel::message::Message;
use crate::kernel::pattern::backoff::{BackoffCore, BackoffRestartBridge, ResetRestartCount, StartChild};
use crate::kernel::sync::Arc;

/// Mirrors `org.apache.pekko.pattern.internal.BackoffOnRestartSupervisor`.
pub(crate) struct BackoffOnRestartSupervisor {
  core: BackoffCore,
  strategy: SupervisorStrategy,
  bridge: Arc<BackoffRestartBridge>,
}

impl BackoffOnRestartSupervisor {
  pub(crate) fn new(core: BackoffCore, strategy: SupervisorStrategy) -> Self {
    Self { core, strategy, bridge: Arc::new(BackoffRestartBridge::new()) }
  }

  fn handle_terminated(&mut self, context: &mut ActorContext<'_>, terminated: &Terminated) -> Result<(), ActorError> {
    if self.bridge.take_waiting_if_matches(terminated.target()) {
      self.core.clear_child();
      self.core.schedule_start_child(context)?;
      let next_count = self.core.restart_count().saturating_add(1);
      self.core.set_restart_count(next_count);
      self.bridge.set_restart_count(next_count);
    } else {
      let self_ref = context.self_ref();
      context.stop(&self_ref);
    }
    Ok(())
  }

  fn handle_message_to_child(&self, context: &mut ActorContext<'_>, message: Message) {
    if let Some(child) = self.core.child() {
      child.forward(message, context);
    } else {
      self.core.handle_stopped_message(context, message);
    }
  }
}

impl Actor for BackoffOnRestartSupervisor {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.bridge.bind_context(context.self_ref(), context.system());
    self.core.start_child(context);
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    let inner = self.strategy.clone();
    let bridge = Arc::clone(&self.bridge);
    let max_nr_of_retries = inner.max_nr_of_retries();
    let within_time_range = inner.within_time_range();

    SupervisorStrategy::one_for_one_with_window(RestartLimit::unlimited(), RestartWindow::Unbounded)
      .with_observers_of(&inner)
      .with_context_decider(move |ctx, child_ref, cause| {
        match inner.decide_for_child_with_context(ctx, child_ref, cause) {
          | Directive::Restart => {
            let schedule_reset = bridge.on_restart_decision(child_ref, max_nr_of_retries, within_time_range.is_some());
            if let (Some(window), Some((system, self_ref, seen_count))) = (within_time_range, schedule_reset) {
              let scheduler = system.scheduler();
              let executor = system.default_task_executor();
              let dead_letters = system.dead_letters();
              let scheduled = scheduler.schedule_once_message(
                window,
                self_ref,
                Message::new(ResetRestartCount { current: seen_count }),
                dead_letters,
                executor,
              );
              // Pekko's `scheduleOnce` throws out of the decider here, which
              // fails this supervisor; escalating hands the failure to its
              // parent the same way instead of counting against a window that
              // never reopens.
              if scheduled.is_err() {
                return Directive::Escalate;
              }
            }
            Directive::Stop
          },
          | other => other,
        }
      })
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(terminated) = message.downcast_ref::<Terminated>() {
      return self.handle_terminated(context, terminated);
    }

    if message.is::<StartChild>() && self.bridge.is_waiting_for_child() {
      return Ok(());
    }

    let before_count = self.core.restart_count();
    let result = self.core.handle_backoff(context, message);
    let after_count = self.core.restart_count();
    if after_count != before_count {
      self.bridge.set_restart_count(after_count);
    }
    if let Some(remaining) = result? {
      self.handle_message_to_child(context, remaining);
    }
    Ok(())
  }
}
