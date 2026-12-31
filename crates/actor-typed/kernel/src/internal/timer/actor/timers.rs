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
  sync::atomic::{AtomicUsize, Ordering},
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::actor_ref::ActorRef as ClassicActorRef,
  actor::scheduler::{FnSchedulerTask, InlineTaskExecutor, ScheduleError, Scheduler},
  drop_one_by_one::DropOneByOne,
};
use fraktor_actor_typed_domain::timer::TimerInterceptDecision;
use spin::Mutex;

use crate::{
  internal::timer::{
    actor::{ActorTimersHandle, KeyClaim, TimerTable},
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
/// `Eq`, `Clone` and `Drop` of keys and messages are code of the user, and may
/// use the same timers. None of them runs while the lock of the table is held.
pub(crate) struct ActorTimers<T> {
  owner: usize,
  self_ref: ClassicActorRef,
  scheduler: Arc<dyn Scheduler>,
  timers: Mutex<TimerTable<T>>,
}

impl<T: Clone + Send + Sync + 'static> ActorTimers<T> {
  /// Creates the timers of the actor `self_ref`, sending through `scheduler`.
  pub(crate) fn new(self_ref: ClassicActorRef, scheduler: Arc<dyn Scheduler>) -> Self {
    let owner = NEXT_OWNER.fetch_add(1, Ordering::Relaxed);
    Self { owner, self_ref, scheduler, timers: Mutex::new(TimerTable::new()) }
  }

  fn start_timer(&self, key: TimerKey, msg: T, delay: Duration, repeat: Repeat) -> Result<(), ScheduleError> {
    let message_type = (&msg as &dyn Any)
      .downcast_ref::<ErasedTimerPayload>()
      .map_or_else(|| ErasedTimerPayload::unwrapped_type_id(&msg), ErasedTimerPayload::message_type_id);
    let (generation, replaced) =
      KeyClaim::open(&self.timers, &key).start(Arc::new(msg), !matches!(repeat, Repeat::Once));
    for old_timer in replaced {
      if let Some(old_task) = old_timer.task {
        old_task.cancel();
      }
    }
    let timer_msg = TimerMsg::new(key, generation, self.owner, message_type);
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
    let task = match scheduled {
      | Ok(task) => task,
      | Err(error) => {
        let removed = self.timers.lock().take(generation);
        drop(removed);
        return Err(error);
      },
    };
    let cancel_now = self.timers.lock().reserve(generation, task);
    if let Some(task) = cancel_now {
      task.cancel();
    }
    Ok(())
  }

  /// The generation of the timer that `key` names, as `timers.get(key)` finds
  /// it: in the timers as they are now, whatever `Eq` changes meanwhile.
  fn generation_of(&self, key: &TimerKey) -> Option<u64> {
    let keys = self.timers.lock().keys();
    keys.iter().find(|(_, named)| named == key).map(|(generation, _)| *generation)
  }

  /// The generation of the timer that the key of `msg` names, and whether it
  /// repeats.
  ///
  /// A generation is of one timer of its owner. So the keys are compared only
  /// for a message whose own timer has ended.
  fn active_timer(&self, msg: &TimerMsg) -> Option<(u64, bool)> {
    let own = if msg.owner() == self.owner { self.timers.lock().repeats(msg.generation()) } else { None };
    match own {
      | Some(repeat) => Some((msg.generation(), repeat)),
      | None => self.generation_of(msg.key()).map(|generation| (generation, false)),
    }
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
    self.generation_of(key).is_some()
  }

  fn cancel(&self, key: &TimerKey) {
    for timer in KeyClaim::open(&self.timers, key).cancel() {
      if let Some(task) = timer.task {
        task.cancel();
      }
    }
  }

  fn cancel_all(&self) {
    self.cancel_every_timer();
  }
}

impl<T: Clone + Send + Sync + 'static> ActorTimersHandle<T> for ActorTimers<T> {
  fn intercept(&self, log: &dyn ActorLogger, msg: &TimerMsg) -> Option<T> {
    let (active_generation, repeat) = self.active_timer(msg).unwrap_or((0, false));
    let decision = TimerInterceptDecision::decide(self.owner, msg.owner(), active_generation, msg.generation(), repeat);
    let handed = match decision {
      | TimerInterceptDecision::DeliverAndKeep => {
        let message = self.timers.lock().message(active_generation);
        message
      },
      | TimerInterceptDecision::DeliverAndRemove => {
        let ended = self.timers.lock().take(active_generation);
        ended.map(|timer| timer.msg)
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
    handed.map(|message| Arc::try_unwrap(message).unwrap_or_else(|shared| T::clone(&shared)))
  }

  fn cancel_every_timer(&self) {
    let mut cancelled = DropOneByOne(self.timers.lock().take_all());
    for timer in cancelled.iter_mut() {
      if let Some(task) = timer.task.take() {
        task.cancel();
      }
    }
  }
}
