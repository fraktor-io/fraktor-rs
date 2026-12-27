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

//! Bridges an erased [`TimerSchedulerImpl`] to [`ActorTimers<ErasedTimerPayload>`].

use alloc::{boxed::Box, sync::Arc};
use core::{any::Any, time::Duration};

use fraktor_actor_kernel::kernel::actor::scheduler::ScheduleError;

use crate::{
  internal::timer::{actor::ActorTimers, ErasedTimerPayload, TimerSchedulerImpl},
  timer::TimerKey,
};

/// Adapts [`ActorTimers<ErasedTimerPayload>`] to
/// `TimerSchedulerImpl<Arc<dyn Any + Send + Sync>>` using the caller's
/// message-cloning function.
pub(crate) struct ErasedTimerAdapter {
  timers: Arc<ActorTimers<ErasedTimerPayload>>,
  clone_message: fn(&(dyn Any + Send + Sync)) -> Box<dyn Any + Send>,
}

impl ErasedTimerAdapter {
  pub(crate) fn new(
    timers: Arc<ActorTimers<ErasedTimerPayload>>,
    clone_message: fn(&(dyn Any + Send + Sync)) -> Box<dyn Any + Send>,
  ) -> Self {
    Self { timers, clone_message }
  }
}

impl TimerSchedulerImpl<Arc<dyn Any + Send + Sync>> for ErasedTimerAdapter {
  fn start_single_timer(
    &self,
    key: TimerKey,
    msg: Arc<dyn Any + Send + Sync>,
    delay: Duration,
  ) -> Result<(), ScheduleError> {
    self.timers.start_single_timer(key, ErasedTimerPayload::new(msg, self.clone_message), delay)
  }

  fn start_timer_with_fixed_delay(
    &self,
    key: TimerKey,
    msg: Arc<dyn Any + Send + Sync>,
    delay: Duration,
  ) -> Result<(), ScheduleError> {
    self.timers.start_timer_with_fixed_delay(key, ErasedTimerPayload::new(msg, self.clone_message), delay)
  }

  fn start_timer_with_fixed_delay_with_initial(
    &self,
    key: TimerKey,
    msg: Arc<dyn Any + Send + Sync>,
    initial_delay: Duration,
    delay: Duration,
  ) -> Result<(), ScheduleError> {
    self.timers.start_timer_with_fixed_delay_with_initial(
      key,
      ErasedTimerPayload::new(msg, self.clone_message),
      initial_delay,
      delay,
    )
  }

  fn start_timer_at_fixed_rate(
    &self,
    key: TimerKey,
    msg: Arc<dyn Any + Send + Sync>,
    interval: Duration,
  ) -> Result<(), ScheduleError> {
    self.timers.start_timer_at_fixed_rate(key, ErasedTimerPayload::new(msg, self.clone_message), interval)
  }

  fn start_timer_at_fixed_rate_with_initial(
    &self,
    key: TimerKey,
    msg: Arc<dyn Any + Send + Sync>,
    initial_delay: Duration,
    interval: Duration,
  ) -> Result<(), ScheduleError> {
    self.timers.start_timer_at_fixed_rate_with_initial(
      key,
      ErasedTimerPayload::new(msg, self.clone_message),
      initial_delay,
      interval,
    )
  }

  fn is_timer_active(&self, key: &TimerKey) -> bool {
    self.timers.is_timer_active(key)
  }

  fn cancel(&self, key: &TimerKey) {
    self.timers.cancel(key);
  }

  fn cancel_all(&self) {
    self.timers.cancel_all();
  }
}
