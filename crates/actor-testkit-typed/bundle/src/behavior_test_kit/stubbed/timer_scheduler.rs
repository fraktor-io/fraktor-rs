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

use std::{
  any::Any,
  mem,
  sync::{Arc, Mutex, PoisonError},
  time::Duration,
};

use fraktor_actor_kernel::kernel::{actor::scheduler::ScheduleError, drop_one_by_one::DropOneByOne};
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  internal::timer::TimerSchedulerImpl,
  timer::{TimerKey, TimerMode},
};

use crate::behavior_test_kit::{effect::Effect, effect::TimerScheduled, effect_queue::EffectQueue};

/// An active timer: its key, how to send its message to the actor, and its
/// mode.
type ActiveTimerEntry = (TimerKey, Arc<dyn Fn() + Send + Sync>, TimerMode);
/// The active timers of one actor in the order they were started; a restart of
/// a key keeps its place, as Pekko's `activeTimers` map does for the few keys
/// an actor holds (`EffectfulActorContext.scala:164`). An entry sends its own
/// message, so the table does not name the message type, and a child that
/// started with its message type erased hands its table to its test kit. Each message is dropped by
/// itself.
pub(crate) type ActiveTimers = Arc<Mutex<DropOneByOne<Vec<ActiveTimerEntry>>>>;

type RecordTimerMessageFn<M, E> = Arc<dyn Fn(&M) -> Result<E, Arc<dyn Any + Send + Sync>> + Send + Sync>;

/// Records `TimerScheduled` and `TimerCancelled` effects into the owning
/// `StubbedActorContext`'s shared effect queue.
///
/// Mirrors `EffectfulActorContext.mkTimer` (`EffectfulActorContext.scala:163-209`).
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
    let active_timers = Arc::clone(&self.active_timers);
    let send_action: Arc<dyn Fn() + Send + Sync> = Arc::new(move || {
      let (to_send, removed) = {
        let mut guard = active_timers.lock().unwrap_or_else(PoisonError::into_inner);
        match guard.iter().position(|(key, ..)| *key == send_key) {
          | Some(index) if guard[index].2 == TimerMode::SingleMode => {
            let removed = guard.remove(index);
            (Some(Arc::clone(&removed.1)), Some(removed))
          },
          | Some(index) => (Some(Arc::clone(&guard[index].1)), None),
          | None => (None, None),
        }
      };
      drop(removed);
      if let Some(send) = to_send {
        send();
      }
    });

    let deliver = Arc::clone(&self.deliver);
    let entry_msg = Arc::clone(&msg_arc);
    let send_entry: Arc<dyn Fn() + Send + Sync> = Arc::new(move || deliver(&entry_msg));
    let (overriding, previous) = {
      let mut guard = self.active_timers.lock().unwrap_or_else(PoisonError::into_inner);
      let entry = (key.clone(), send_entry, mode);
      let previous = match guard.iter().position(|(active, ..)| *active == key) {
        | Some(index) => Some(mem::replace(&mut guard[index], entry)),
        | None => {
          guard.push(entry);
          None
        },
      };
      (previous.is_some(), previous)
    };
    drop(DropOneByOne(previous));

    let effect = match recorded_msg {
      | Ok(typed) => TimerScheduled::new(key, typed, delay, mode, overriding, send_action),
      | Err(erased) => TimerScheduled::new_erased(key, erased, delay, mode, overriding, send_action),
    };
    self.effects.push(Effect::TimerScheduled(effect));
  }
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
    let guard = self.active_timers.lock().unwrap_or_else(PoisonError::into_inner);
    guard.iter().any(|(active, ..)| active == key)
  }

  fn cancel(&self, key: &TimerKey) {
    let removed = {
      let mut guard = self.active_timers.lock().unwrap_or_else(PoisonError::into_inner);
      guard.iter().position(|(active, ..)| active == key).map(|index| guard.remove(index))
    };
    if removed.is_some() {
      self.effects.push(Effect::TimerCancelled(key.clone()));
    }
    drop(removed);
  }

  fn cancel_all(&self) {
    let drained = {
      let mut guard = self.active_timers.lock().unwrap_or_else(PoisonError::into_inner);
      mem::take(&mut *guard)
    };
    // Records the cancellations in the order the timers started, then drops
    // the messages after the lock is released.
    for (key, ..) in &*drained {
      self.effects.push(Effect::TimerCancelled(key.clone()));
    }
    drop(drained);
  }
}
