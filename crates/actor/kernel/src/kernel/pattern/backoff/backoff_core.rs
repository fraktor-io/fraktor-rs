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

//! Shared state and message handling for backoff supervisors.

use alloc::string::String;
use core::time::Duration;

use fraktor_actor_kernel_domain::pattern::BackoffResetPolicy;

use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::scheduler::ScheduleError;
use crate::kernel::actor::supervision::ActorError;
use crate::kernel::actor::{ActorContext, Props};
use crate::kernel::message::Message;
use crate::kernel::pattern::backoff::{ResetRestartCount, StartChild};
use crate::kernel::pattern::{
  backoff::CurrentChild, backoff::GetCurrentChild, backoff::GetRestartCount, backoff::HandlingWhileStopped,
  backoff::Reset, backoff::RestartCount, calculate_delay,
};

/// Mirrors `org.apache.pekko.pattern.HandleBackoff`.
pub(crate) struct BackoffCore {
  child_props: Props,
  child_name: String,
  reset: BackoffResetPolicy,
  min_backoff: Duration,
  max_backoff: Duration,
  random_factor: f64,
  handling_while_stopped: HandlingWhileStopped,
  child: Option<ActorRef>,
  restart_count: u32,
  final_stop_message_received: bool,
}

impl BackoffCore {
  pub(crate) fn new(
    child_props: Props,
    child_name: String,
    min_backoff: Duration,
    max_backoff: Duration,
    reset: BackoffResetPolicy,
    random_factor: f64,
    handling_while_stopped: HandlingWhileStopped,
  ) -> Self {
    Self {
      child_props,
      child_name,
      reset,
      min_backoff,
      max_backoff,
      random_factor,
      handling_while_stopped,
      child: None,
      restart_count: 0,
      final_stop_message_received: false,
    }
  }

  /// Starts and watches the child, unless it runs already
  /// (`HandleBackoff.scala:41-43`).
  ///
  /// # Errors
  ///
  /// Returns why the child cannot be created, which fails the supervisor as the
  /// exception of Pekko's `actorOf` does.
  pub(crate) fn start_child(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    if self.child.is_none() {
      let child = context.actor_of(self.child_props.clone(), &self.child_name)?;
      self.child = Some(context.watch(&child)?);
    }
    Ok(())
  }

  pub(crate) fn child(&self) -> Option<&ActorRef> {
    self.child.as_ref()
  }

  pub(crate) fn clear_child(&mut self) {
    self.child = None;
  }

  pub(crate) fn restart_count(&self) -> u32 {
    self.restart_count
  }

  pub(crate) fn set_restart_count(&mut self, count: u32) {
    self.restart_count = count;
  }

  pub(crate) fn final_stop_message_received(&self) -> bool {
    self.final_stop_message_received
  }

  pub(crate) fn mark_final_stop_message_received(&mut self) {
    self.final_stop_message_received = true;
  }

  fn next_delay(&self) -> Duration {
    calculate_delay(self.restart_count, self.min_backoff, self.max_backoff, self.random_factor)
  }

  /// Schedules `StartChild` to this supervisor after the current back-off delay.
  ///
  /// # Errors
  ///
  /// Returns the scheduler's refusal, as Pekko's `scheduleOnce` throws when
  /// it cannot take the delay, so the caller neither counts a restart nor
  /// waits for a child that will never be started.
  pub(crate) fn schedule_start_child(&self, context: &ActorContext<'_>) -> Result<(), ScheduleError> {
    schedule_once_to_self(context, self.next_delay(), Message::new(StartChild))
  }

  pub(crate) fn handle_stopped_message(&self, context: &mut ActorContext<'_>, message: Message) {
    match &self.handling_while_stopped {
      | HandlingWhileStopped::ForwardDeadLetters => {
        context.dead_letters().forward(message, context);
      },
      | HandlingWhileStopped::ForwardTo(handler) => {
        handler.forward(message, context);
      },
      | HandlingWhileStopped::ReplyWith(reply) => {
        context.sender().send_message(reply.clone(), context.self_ref());
      },
    }
  }

  /// Handles the common backoff messages (`StartChild`, `Reset`,
  /// `ResetRestartCount`, `GetRestartCount`, `GetCurrentChild`, and messages
  /// from the child). Returns `Ok(Some(message))` when the message is an
  /// ordinary user message for the child.
  ///
  /// # Errors
  ///
  /// Returns why the child cannot be created, or the scheduler's refusal of the
  /// automatic reset. Both fail the supervisor as the exceptions of Pekko's
  /// `actorOf` and `scheduleOnce` do.
  pub(crate) fn handle_backoff(
    &mut self,
    context: &mut ActorContext<'_>,
    message: Message,
  ) -> Result<Option<Message>, ActorError> {
    if message.is::<StartChild>() {
      self.start_child(context)?;
      if let BackoffResetPolicy::Auto(reset_backoff) = self.reset {
        if self.restart_count > 0 {
          schedule_once_to_self(
            context,
            reset_backoff,
            Message::new(ResetRestartCount { current: self.restart_count }),
          )?;
        }
      }
      return Ok(None);
    }

    if message.is::<Reset>() {
      match self.reset {
        | BackoffResetPolicy::Manual => self.restart_count = 0,
        | BackoffResetPolicy::Auto(_) => context.unhandled(Reset),
      }
      return Ok(None);
    }

    if let Some(reset_count) = message.downcast_ref::<ResetRestartCount>() {
      if reset_count.current == self.restart_count && self.restart_count > 0 {
        self.restart_count = 0;
      }
      return Ok(None);
    }

    if message.is::<GetRestartCount>() {
      context.sender().tell(RestartCount::new(self.restart_count), context.self_ref());
      return Ok(None);
    }

    if message.is::<GetCurrentChild>() {
      context.sender().tell(CurrentChild::new(self.child.clone()), context.self_ref());
      return Ok(None);
    }

    if self.child.as_ref().is_some_and(|child| child == &context.sender()) {
      context.parent().send_message(message, context.self_ref());
      return Ok(None);
    }

    Ok(Some(message))
  }
}

fn schedule_once_to_self(context: &ActorContext<'_>, delay: Duration, message: Message) -> Result<(), ScheduleError> {
  let system = context.system();
  let scheduler = system.scheduler();
  let executor = context.task_executor();
  let self_ref = context.self_ref();
  let dead_letters = context.dead_letters();
  scheduler.schedule_once_message(delay, self_ref, message, dead_letters, executor).map(drop)
}
