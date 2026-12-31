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

//! The timers of a typed actor on the actor system.

use alloc::{format, sync::Arc};
use core::{
  any::Any,
  mem,
  sync::atomic::{AtomicUsize, Ordering},
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::actor_ref::ActorRef as ClassicActorRef,
  actor::scheduler::{FnSchedulerTask, InlineTaskExecutor, ScheduleError, Scheduler},
};
use fraktor_actor_typed_domain::timer::{TimerGeneration, TimerInterceptDecision};
use spin::Mutex;

use crate::{
  internal::timer::{
    actor::{ActorTimer, ActorTimersHandle, TimerMap},
    ErasedTimerPayload, TimerMsg, TimerSchedulerImpl,
  },
  logging::{ActorLogger, LogLevel},
  timer::TimerKey,
};

/// Hands out a distinct owner to each set of timers.
static NEXT_OWNER: AtomicUsize = AtomicUsize::new(1);

/// How a timer repeats.
///
/// Mirrors `TimerSchedulerImpl.TimerMode`.
#[derive(Clone, Copy)]
enum Repeat {
  Once,
  FixedDelay(Duration),
  FixedRate(Duration),
}

/// The timers of one typed actor.
///
/// Mirrors `TimerSchedulerImpl`: each key names at most one active timer, and
/// starting a key again cancels the timer it named. A timer sends a
/// [`TimerMsg`] of its generation to the actor through the system's
/// scheduler; the actor hands the behavior the timer's message only while the
/// key still names that generation, and a single timer is removed when its
/// message is handed over.
///
/// As in Pekko, the timers are an immutable map in a variable. Each lookup reads
/// the variable once, and each change writes back the map that it has made from
/// what it read. So a timer that `Eq` of a key starts or cancels while `updated`
/// or `timers -= key` looks the key up is lost from the map, and its reservation
/// stays as it is (`TimerSchedulerImpl.scala:136-137,150-153`). Like those of
/// Pekko, the timers belong to their actor, and only its own thread uses them.
///
/// The lock guards the variable alone. `Eq`, `Clone` and `Drop` of keys and
/// messages are code of the user, and may use the same timers. None of them runs
/// while the lock is held.
pub(crate) struct ActorTimers<T> {
  owner: usize,
  self_ref: ClassicActorRef,
  scheduler: Arc<dyn Scheduler>,
  /// The next generation, and the active timers.
  timers: Mutex<(TimerGeneration, TimerMap<T>)>,
}

impl<T: Clone + Send + Sync + 'static> ActorTimers<T> {
  /// Creates the timers of the actor `self_ref`, sending through `scheduler`.
  pub(crate) fn new(self_ref: ClassicActorRef, scheduler: Arc<dyn Scheduler>) -> Self {
    let owner = NEXT_OWNER.fetch_add(1, Ordering::Relaxed);
    Self { owner, self_ref, scheduler, timers: Mutex::new((TimerGeneration::initial(), TimerMap::empty())) }
  }

  /// Starts a timer in place of the one that `key` names so far.
  ///
  /// Mirrors `startTimer` (`TimerSchedulerImpl.scala:112-138`): a task that
  /// refuses its cancel leaves the old timer in place, and a scheduler that
  /// fails leaves no timer.
  ///
  /// `cancel()` of the old task and the scheduler are code of the user, which
  /// may start `key` again. The timer of this call then takes the place of that
  /// one, whose task is not cancelled (`TimerSchedulerImpl.scala:136-137,150-153`).
  ///
  /// The drop of an old message may start `key` as well. So the old timers go
  /// last, and that start finds the timer of this call.
  fn start_timer(&self, key: TimerKey, msg: T, delay: Duration, repeat: Repeat) -> Result<(), ScheduleError> {
    let message_type = (&msg as &dyn Any)
      .downcast_ref::<ErasedTimerPayload>()
      .map_or_else(|| ErasedTimerPayload::unwrapped_type_id(&msg), ErasedTimerPayload::message_type_id);
    let mut next_timer = ActorTimer::new(key, msg, !matches!(repeat, Repeat::Once));
    let named = self.timers().get(next_timer.key()).cloned();
    let replaced = named.map(|old_timer| (self.cancel_timer(&old_timer), old_timer));
    next_timer.generation = self.next_generation();
    let timer_msg = TimerMsg::new(next_timer.key().clone(), next_timer.generation, self.owner, message_type);
    let self_ref = self.self_ref.clone();
    let task =
      Arc::new(FnSchedulerTask::new(move || self_ref.tell(timer_msg.clone().into_message(), self_ref.no_sender())));
    // The scheduler's thread sends, as with `ExecutionContext.parasitic`
    // (`TimerSchedulerImpl.scala:124-133`), so timers of the same tick arrive
    // in order.
    let executor = Arc::new(InlineTaskExecutor::new());
    let scheduled = match repeat {
      | Repeat::Once => self.scheduler.schedule_once(delay, task, executor),
      | Repeat::FixedDelay(initial_delay) => {
        self.scheduler.schedule_with_fixed_delay(initial_delay, delay, task, executor)
      },
      | Repeat::FixedRate(initial_delay) => self.scheduler.schedule_at_fixed_rate(initial_delay, delay, task, executor),
    };
    let next_timer = next_timer.started(scheduled?);
    drop(self.set_timers(self.timers().updated(next_timer)));
    drop(replaced);
    Ok(())
  }

  /// Cancels the reservation of `timer`, takes away what its key names by then,
  /// and returns the last map. Mirrors `cancelTimer`
  /// (`TimerSchedulerImpl.scala:150-153`).
  ///
  /// A `cancel()` that panics leaves here, and the timer stays.
  fn cancel_timer(&self, timer: &ActorTimer<T>) -> TimerMap<T> {
    timer.cancel();
    self.set_timers(self.timers().removed(timer.key()))
  }

  /// Reads the variable `timers`.
  fn timers(&self) -> TimerMap<T> {
    self.timers.lock().1.clone()
  }

  /// Writes the variable `timers`, and returns the last map. What only that map
  /// holds is dropped behind the lock, where the caller lets go of it.
  fn set_timers(&self, timers: TimerMap<T>) -> TimerMap<T> {
    mem::replace(&mut self.timers.lock().1, timers)
  }

  fn next_generation(&self) -> u64 {
    let mut timers = self.timers.lock();
    let (generation, next) = timers.0.allocate().expect("timer generation counter overflowed");
    timers.0 = next;
    generation
  }
}

impl<T: Clone + Send + Sync + 'static> TimerSchedulerImpl<T> for ActorTimers<T> {
  fn start_single_timer(&self, key: TimerKey, msg: T, delay: Duration) -> Result<(), ScheduleError> {
    self.start_timer(key, msg, delay, Repeat::Once)
  }

  fn start_timer_with_fixed_delay(&self, key: TimerKey, msg: T, delay: Duration) -> Result<(), ScheduleError> {
    self.start_timer(key, msg, delay, Repeat::FixedDelay(delay))
  }

  fn start_timer_with_fixed_delay_with_initial(
    &self,
    key: TimerKey,
    msg: T,
    initial_delay: Duration,
    delay: Duration,
  ) -> Result<(), ScheduleError> {
    self.start_timer(key, msg, delay, Repeat::FixedDelay(initial_delay))
  }

  fn start_timer_at_fixed_rate(&self, key: TimerKey, msg: T, interval: Duration) -> Result<(), ScheduleError> {
    self.start_timer(key, msg, interval, Repeat::FixedRate(interval))
  }

  fn start_timer_at_fixed_rate_with_initial(
    &self,
    key: TimerKey,
    msg: T,
    initial_delay: Duration,
    interval: Duration,
  ) -> Result<(), ScheduleError> {
    self.start_timer(key, msg, interval, Repeat::FixedRate(initial_delay))
  }

  fn is_timer_active(&self, key: &TimerKey) -> bool {
    self.timers().get(key).is_some()
  }

  fn cancel(&self, key: &TimerKey) {
    let named = self.timers().get(key).cloned();
    if let Some(timer) = named {
      drop(self.cancel_timer(&timer));
    }
  }

  fn cancel_all(&self) {
    self.cancel_every_timer();
  }
}

impl<T: Clone + Send + Sync + 'static> ActorTimersHandle<T> for ActorTimers<T> {
  fn intercept(&self, log: &dyn ActorLogger, msg: &TimerMsg) -> Option<T> {
    let named = self.timers().get(msg.key()).cloned();
    let (active_generation, repeat) = named.as_ref().map_or((0, false), |timer| (timer.generation, timer.repeat));
    let decision = TimerInterceptDecision::decide(self.owner, msg.owner(), active_generation, msg.generation(), repeat);
    let handed = match decision {
      | TimerInterceptDecision::DeliverAndKeep => named,
      | TimerInterceptDecision::DeliverAndRemove => {
        if let Some(timer) = &named {
          drop(self.set_timers(self.timers().removed(timer.key())));
        }
        named
      },
      | TimerInterceptDecision::DropRemoved => None,
      | TimerInterceptDecision::DropOldInstance => {
        if log.is_enabled(LogLevel::Debug) {
          log.log(
            LogLevel::Debug,
            &format!("Received timer [{}] from old restarted instance, discarding", msg.key()),
            None,
            None,
          );
        }
        return None;
      },
      | TimerInterceptDecision::DropOldGeneration { expected } => {
        if log.is_enabled(LogLevel::Debug) {
          log.log(
            LogLevel::Debug,
            &format!(
              "Received timer [{}] from old generation [{}], expected generation [{}], discarding",
              msg.key(),
              msg.generation(),
              expected
            ),
            None,
            None,
          );
        }
        return None;
      },
    };
    if handed.is_none() && log.is_enabled(LogLevel::Debug) {
      log.log(
        LogLevel::Debug,
        &format!("Received timer [{}] that has been removed, discarding", msg.key()),
        None,
        None,
      );
    }
    handed.map(|timer| Arc::try_unwrap(timer).map_or_else(|shared| shared.msg().clone(), ActorTimer::into_msg))
  }

  /// Mirrors `cancelAll` (`TimerSchedulerImpl.scala:155-160`). A timer that a
  /// `cancel()` starts meanwhile leaves the map as well, but nobody cancels its
  /// task. The timers go last, so one that the drop of a message starts stays.
  fn cancel_every_timer(&self) {
    let timers = self.timers();
    for timer in timers.iter() {
      timer.cancel();
    }
    drop(self.set_timers(TimerMap::empty()));
  }
}
