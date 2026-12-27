// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The typed view of an erased timer scheduler.

use alloc::{boxed::Box, sync::Arc};
use core::{any::Any, marker::PhantomData, time::Duration};

use fraktor_actor_kernel::kernel::actor::scheduler::ScheduleError;

use crate::{internal::timer::TimerSchedulerImpl, timer::TimerKey};

/// Shows the timer scheduler an [`ErasedActorContext`](crate::internal::context::erased::ErasedActorContext)
/// returns to a behavior of `U` as its timer scheduler.
pub(crate) struct ErasedTimerSchedulerView<U> {
  erased: Arc<dyn TimerSchedulerImpl<Arc<dyn Any + Send + Sync>>>,
  _message: PhantomData<fn(U)>,
}

impl<U: Clone + Send + Sync + 'static> ErasedTimerSchedulerView<U> {
  /// Shows `erased` as the timer scheduler of a behavior of `U`.
  pub(crate) fn new(erased: Arc<dyn TimerSchedulerImpl<Arc<dyn Any + Send + Sync>>>) -> Self {
    Self { erased, _message: PhantomData }
  }

  /// Makes an owned, boxed copy of `message`, a message of type `U`.
  ///
  /// # Panics
  ///
  /// Panics when `message` is not of type `U`: the erased scheduler hands
  /// back only the messages this view gave it.
  pub(crate) fn clone_message(message: &(dyn Any + Send + Sync)) -> Box<dyn Any + Send> {
    match message.downcast_ref::<U>() {
      | Some(message) => Box::new(message.clone()),
      | None => panic!("a timer of messages of type {} holds a message of another type", core::any::type_name::<U>()),
    }
  }
}

impl<U: Clone + Send + Sync + 'static> TimerSchedulerImpl<U> for ErasedTimerSchedulerView<U> {
  fn start_single_timer(&self, key: TimerKey, msg: U, delay: Duration) -> Result<(), ScheduleError> {
    self.erased.start_single_timer(key, Arc::new(msg), delay)
  }

  fn start_timer_with_fixed_delay(&self, key: TimerKey, msg: U, delay: Duration) -> Result<(), ScheduleError> {
    self.erased.start_timer_with_fixed_delay(key, Arc::new(msg), delay)
  }

  fn start_timer_with_fixed_delay_with_initial(
    &self,
    key: TimerKey,
    msg: U,
    initial_delay: Duration,
    delay: Duration,
  ) -> Result<(), ScheduleError> {
    self.erased.start_timer_with_fixed_delay_with_initial(key, Arc::new(msg), initial_delay, delay)
  }

  fn start_timer_at_fixed_rate(&self, key: TimerKey, msg: U, interval: Duration) -> Result<(), ScheduleError> {
    self.erased.start_timer_at_fixed_rate(key, Arc::new(msg), interval)
  }

  fn start_timer_at_fixed_rate_with_initial(
    &self,
    key: TimerKey,
    msg: U,
    initial_delay: Duration,
    interval: Duration,
  ) -> Result<(), ScheduleError> {
    self.erased.start_timer_at_fixed_rate_with_initial(key, Arc::new(msg), initial_delay, interval)
  }

  fn is_timer_active(&self, key: &TimerKey) -> bool {
    self.erased.is_timer_active(key)
  }

  fn cancel(&self, key: &TimerKey) {
    self.erased.cancel(key);
  }

  fn cancel_all(&self) {
    self.erased.cancel_all();
  }
}
