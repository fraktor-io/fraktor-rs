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

//! `TimerSchedulerImpl` for `StubbedActorContext` / `BehaviorTestKit`.

use std::{any::Any, sync::Arc, time::Duration};

use fraktor_actor_kernel::kernel::actor::scheduler::ScheduleError;
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  internal::timer::TimerSchedulerImpl,
  timer::{TimerKey, TimerMode},
};

use crate::behavior_test_kit::{
  effect::Effect,
  effect::TimerScheduled,
  effect_queue::EffectQueue,
  stubbed::{ActiveTimer, ActiveTimers, TimerMap},
};

type RecordTimerMessageFn<M, E> = Arc<dyn Fn(&M) -> Result<E, Arc<dyn Any + Send + Sync>> + Send + Sync>;

/// Records `TimerScheduled` and `TimerCancelled` effects into the owning
/// `StubbedActorContext`'s shared effect queue.
///
/// Mirrors `EffectfulActorContext.mkTimer` (`EffectfulActorContext.scala:163-209`).
/// As there, the timers are an immutable map in a variable. Each lookup of a key
/// reads the variable once, and each change writes back the map that it has made
/// from what it read. So a timer that `Eq` of a key starts or cancels while `+=`
/// or `-=` looks the key up is lost from the map, although its effect is
/// recorded. Like those of Pekko, the timers are for one thread at a time.
///
/// `M` is the type of the scheduled messages: the actor's message type, or an
/// erased form of it for a child that starts before its type is known; `E` is
/// the message type stored in the actor's effect queue.
pub(crate) struct StubbedTimerScheduler<M: 'static, E: 'static = M> {
  deliver: Arc<dyn Fn(&M) + Send + Sync>,
  record_message: RecordTimerMessageFn<M, E>,
  effects: EffectQueue<E>,
  active_timers: ActiveTimers,
}

impl<T: Clone + Send + Sync + 'static> StubbedTimerScheduler<T, T> {
  /// Creates a stubbed timer scheduler that sends to `self_ref` and records
  /// into `effects`, over the actor's `active_timers`, which every scheduler
  /// of the actor shares.
  pub(crate) fn new(self_ref: ActorRef<T>, effects: EffectQueue<T>, active_timers: ActiveTimers) -> Self {
    Self::delivering(
      Arc::new(move |message: &T| self_ref.tell(message.clone())),
      Arc::new(|message: &T| Ok(message.clone())),
      effects,
      active_timers,
    )
  }
}

impl<M: Clone + Send + Sync + 'static, E: 'static> StubbedTimerScheduler<M, E> {
  /// Creates a stubbed timer scheduler that sends a message with `deliver`,
  /// maps a scheduled message for the effect record with `record_message`, and
  /// records into `effects`, over the actor's `active_timers`.
  pub(crate) fn delivering(
    deliver: Arc<dyn Fn(&M) + Send + Sync>,
    record_message: RecordTimerMessageFn<M, E>,
    effects: EffectQueue<E>,
    active_timers: ActiveTimers,
  ) -> Self {
    Self { deliver, record_message, effects, active_timers }
  }

  fn start_timer(&self, key: TimerKey, msg: M, delay: Duration, mode: TimerMode) {
    let msg_arc = Arc::new(msg);
    // Run user-defined message cloning before updating `active_timers` or
    // touching `self.effects` so a reentrant `Clone` calling any scheduler of
    // this actor observes consistent state and records in completion order.
    let recorded_msg = (self.record_message)(&msg_arc);
    let send_key = key.clone();
    let active_timers = self.active_timers.clone();
    let send_action: Arc<dyn Fn() + Send + Sync> = Arc::new(move || {
      let named = active_timers.snapshot().get(&send_key).cloned();
      if let Some(timer) = named {
        if timer.mode == TimerMode::SingleMode {
          remove(&active_timers, &send_key);
        }
        timer.send();
      }
    });

    let deliver = Arc::clone(&self.deliver);
    let entry_msg = Arc::clone(&msg_arc);
    let timer = ActiveTimer::new(Arc::new(move || deliver(&entry_msg)), mode);
    let overriding = self.active_timers.snapshot().get(&key).is_some();
    let before = self.active_timers.snapshot();
    let last = self.active_timers.replace(before.updated(&key, timer));
    let effect = match recorded_msg {
      | Ok(typed) => TimerScheduled::new(key, typed, delay, mode, overriding, send_action),
      | Err(erased) => TimerScheduled::new_erased(key, erased, delay, mode, overriding, send_action),
    };
    self.effects.push(Effect::TimerScheduled(effect));
    // The timers have changed, and the effect says so, before `Drop` of a message can use them.
    drop((before, last));
  }
}

/// Mirrors `activeTimers -= key`.
fn remove(active_timers: &ActiveTimers, key: &TimerKey) {
  let before = active_timers.snapshot();
  let last = active_timers.replace(before.removed(key));
  drop((before, last));
}

impl<M: Clone + Send + Sync + 'static, E: Send + 'static> TimerSchedulerImpl<M> for StubbedTimerScheduler<M, E> {
  fn start_single_timer(&self, key: TimerKey, msg: M, delay: Duration) -> Result<(), ScheduleError> {
    self.start_timer(key, msg, delay, TimerMode::SingleMode);
    Ok(())
  }

  fn start_timer_with_fixed_delay(&self, key: TimerKey, msg: M, delay: Duration) -> Result<(), ScheduleError> {
    self.start_timer(key, msg, delay, TimerMode::FixedDelayMode);
    Ok(())
  }

  fn start_timer_with_fixed_delay_with_initial(
    &self,
    key: TimerKey,
    msg: M,
    initial_delay: Duration,
    delay: Duration,
  ) -> Result<(), ScheduleError> {
    self.start_timer(key, msg, delay, TimerMode::FixedDelayModeWithInitialDelay(initial_delay));
    Ok(())
  }

  fn start_timer_at_fixed_rate(&self, key: TimerKey, msg: M, interval: Duration) -> Result<(), ScheduleError> {
    self.start_timer(key, msg, interval, TimerMode::FixedRateMode);
    Ok(())
  }

  fn start_timer_at_fixed_rate_with_initial(
    &self,
    key: TimerKey,
    msg: M,
    initial_delay: Duration,
    interval: Duration,
  ) -> Result<(), ScheduleError> {
    self.start_timer(key, msg, interval, TimerMode::FixedRateModeWithInitialDelay(initial_delay));
    Ok(())
  }

  fn is_timer_active(&self, key: &TimerKey) -> bool {
    self.active_timers.snapshot().get(key).is_some()
  }

  fn cancel(&self, key: &TimerKey) {
    if self.active_timers.snapshot().get(key).is_some() {
      self.effects.push(Effect::TimerCancelled(key.clone()));
      remove(&self.active_timers, key);
    }
  }

  fn cancel_all(&self) {
    let cancelled = self.active_timers.replace(TimerMap::default());
    // Records the cancellations in the order the timers started, then drops
    // the messages.
    for key in cancelled.keys() {
      self.effects.push(Effect::TimerCancelled(key.clone()));
    }
    drop(cancelled);
  }
}
