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

//! Actor-local [`TimerScheduler`](super::TimerScheduler) implementation.

use alloc::collections::BTreeMap;
use alloc::string::String;
use core::time::Duration;

use super::{
  InfluenceReceiveTimeoutTimerMsg, NotInfluenceReceiveTimeoutTimerMsg, TimerEntry, TimerInterceptOutcome, TimerMode,
  TimerMsgHeader, TimerOwnerId, TimerScheduler,
};
use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::scheduler::{ScheduleError, Scheduler, TaskExecutor};
use crate::kernel::execution_host;
use crate::kernel::message::Message;
use crate::kernel::sync::Arc;

#[cfg(test)]
#[path = "scheduler_impl_test.rs"]
mod tests;

/// Predicate that classifies whether a user message does not reset receive
/// timeout.
use core::mem;
type NotInfluenceCheck = Arc<dyn Fn(&Message) -> bool + Send + Sync>;

/// Actor-scoped timer state machine.
///
/// Mirrors `org.apache.pekko.actor.TimerSchedulerImpl`. The `task_executor`
/// parameter corresponds to Pekko's actor-specific `ctx.dispatcher`, ensuring
/// scheduled deliveries enqueue onto the owning actor's mailbox via its
/// dispatcher.
pub(crate) struct TimerSchedulerImpl {
  owner: TimerOwnerId,
  self_ref: ActorRef,
  dead_letters: ActorRef,
  scheduler: Arc<dyn Scheduler>,
  task_executor: Arc<dyn TaskExecutor>,
  not_influence_check: NotInfluenceCheck,
  timers: BTreeMap<String, TimerEntry>,
  timer_gen: u64,
}

impl TimerSchedulerImpl {
  /// Creates a new timer scheduler with a fresh [`TimerOwnerId`].
  ///
  /// `task_executor` is the owning actor's dispatcher executor (Pekko
  /// `ctx.dispatcher`).
  pub(crate) fn new(
    self_ref: ActorRef,
    dead_letters: ActorRef,
    scheduler: Arc<dyn Scheduler>,
    task_executor: Arc<dyn TaskExecutor>,
    not_influence_check: NotInfluenceCheck,
  ) -> Self {
    Self {
      owner: TimerOwnerId::new(),
      self_ref,
      dead_letters,
      scheduler,
      task_executor,
      not_influence_check,
      timers: BTreeMap::new(),
      timer_gen: 0,
    }
  }

  /// Validates an incoming timer header and unwraps the original user message.
  ///
  /// Checks key first, then owner, then generation, matching Apache Pekko
  /// v2.0.0 (`TimerSchedulerImpl.scala:133-159`). Single-shot timers are
  /// removed upon first matching delivery.
  pub(crate) fn intercept_timer_msg(&mut self, header: &TimerMsgHeader) -> TimerInterceptOutcome {
    let Some(entry) = self.timers.get(&header.key) else {
      return TimerInterceptOutcome::Removed;
    };
    if header.owner != self.owner {
      return TimerInterceptOutcome::OldInstance;
    }
    if entry.generation != header.generation {
      return TimerInterceptOutcome::OldGeneration { expected: entry.generation };
    }
    if entry.repeat {
      TimerInterceptOutcome::Deliver(entry.message.clone())
    } else {
      match self.timers.remove(&header.key) {
        | Some(removed) => TimerInterceptOutcome::Deliver(removed.message),
        | None => TimerInterceptOutcome::Removed,
      }
    }
  }

  /// Takes every timer out, without cancelling it.
  pub(crate) fn take_timers(&mut self) -> impl Iterator<Item = TimerEntry> + use<> {
    mem::take(&mut self.timers).into_values()
  }

  /// Cancels the task of every timer, and keeps the timers with the messages of the user. A task
  /// that panics as it is cancelled leaves them all here, as in Pekko
  /// (`TimerSchedulerImpl.scala:126-131`).
  pub(crate) fn cancel_tasks(&self) {
    for entry in self.timers.values() {
      entry.task.cancel();
    }
  }

  /// Extracts a [`TimerMsgHeader`] from an internal timer envelope, if present.
  pub(crate) fn extract_timer_msg(message: &Message) -> Option<&TimerMsgHeader> {
    if let Some(envelope) = message.downcast_ref::<InfluenceReceiveTimeoutTimerMsg>() {
      Some(&envelope.0)
    } else if let Some(envelope) = message.downcast_ref::<NotInfluenceReceiveTimeoutTimerMsg>() {
      Some(&envelope.0)
    } else {
      None
    }
  }

  fn start_timer(
    &mut self,
    key: &str,
    message: Message,
    timeout: Duration,
    mode: TimerMode,
  ) -> Result<(), ScheduleError> {
    self.cancel(key);
    self.timer_gen += 1;
    let generation = self.timer_gen;
    let header = TimerMsgHeader { key: String::from(key), generation, owner: self.owner.clone() };
    let timer_msg = if (self.not_influence_check)(&message) {
      Message::new(NotInfluenceReceiveTimeoutTimerMsg(header))
    } else {
      Message::new(InfluenceReceiveTimeoutTimerMsg(header))
    };

    let (repeat, scheduled) = match mode {
      | TimerMode::Single => (
        false,
        self.scheduler.schedule_once_message(
          timeout,
          self.self_ref.clone(),
          timer_msg,
          self.dead_letters.clone(),
          Arc::clone(&self.task_executor),
        ),
      ),
      | TimerMode::FixedDelay { initial_delay } => (
        true,
        self.scheduler.schedule_with_fixed_delay_message(
          initial_delay,
          timeout,
          self.self_ref.clone(),
          timer_msg,
          self.dead_letters.clone(),
          Arc::clone(&self.task_executor),
        ),
      ),
      | TimerMode::FixedRate { initial_delay } => (
        true,
        self.scheduler.schedule_at_fixed_rate_message(
          initial_delay,
          timeout,
          self.self_ref.clone(),
          timer_msg,
          self.dead_letters.clone(),
          Arc::clone(&self.task_executor),
        ),
      ),
    };

    let task = scheduled?;
    self.timers.insert(String::from(key), TimerEntry { message, repeat, generation, task });
    Ok(())
  }
}

impl TimerScheduler for TimerSchedulerImpl {
  fn start_single_timer(&mut self, key: &str, message: Message, timeout: Duration) -> Result<(), ScheduleError> {
    self.start_timer(key, message, timeout, TimerMode::Single)
  }

  fn start_timer_with_fixed_delay(
    &mut self,
    key: &str,
    message: Message,
    delay: Duration,
  ) -> Result<(), ScheduleError> {
    self.start_timer_with_fixed_delay_with_initial(key, message, delay, delay)
  }

  fn start_timer_with_fixed_delay_with_initial(
    &mut self,
    key: &str,
    message: Message,
    initial_delay: Duration,
    delay: Duration,
  ) -> Result<(), ScheduleError> {
    self.start_timer(key, message, delay, TimerMode::FixedDelay { initial_delay })
  }

  fn start_timer_at_fixed_rate(
    &mut self,
    key: &str,
    message: Message,
    interval: Duration,
  ) -> Result<(), ScheduleError> {
    self.start_timer_at_fixed_rate_with_initial(key, message, interval, interval)
  }

  fn start_timer_at_fixed_rate_with_initial(
    &mut self,
    key: &str,
    message: Message,
    initial_delay: Duration,
    interval: Duration,
  ) -> Result<(), ScheduleError> {
    self.start_timer(key, message, interval, TimerMode::FixedRate { initial_delay })
  }

  fn is_timer_active(&self, key: &str) -> bool {
    self.timers.contains_key(key)
  }

  fn cancel(&mut self, key: &str) {
    if let Some(entry) = self.timers.remove(key) {
      entry.task.cancel();
    }
  }

  fn cancel_all(&mut self) {
    self.cancel_tasks();
    execution_host::drop_each(self.take_timers());
  }
}

impl Drop for TimerSchedulerImpl {
  /// Cancels and drops the timers that nobody has taken. The scheduler may go while a panic
  /// unwinds, so none leaves it.
  fn drop(&mut self) {
    for entry in self.take_timers() {
      execution_host::ignore_unwind(|| {
        entry.task.cancel();
      });
      execution_host::ignore_unwind(|| drop(entry));
    }
  }
}
