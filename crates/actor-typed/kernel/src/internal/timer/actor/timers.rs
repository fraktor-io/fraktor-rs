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

use alloc::{format, sync::Arc, vec::Vec};
use core::{
  any::Any,
  mem,
  sync::atomic::{AtomicUsize, Ordering},
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::actor_ref::ActorRef as ClassicActorRef,
  actor::scheduler::{FnSchedulerTask, InlineTaskExecutor, ScheduleError, Scheduler},
  collections::drop_one_by_one::DropOneByOne,
};
use fraktor_actor_typed_domain::timer::{TimerGeneration, TimerInterceptDecision};
use spin::Mutex;

use crate::{
  internal::timer::{
    actor::{ActorTimer, ActorTimersHandle},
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
pub(crate) struct ActorTimers<T> {
  owner: usize,
  self_ref: ClassicActorRef,
  scheduler: Arc<dyn Scheduler>,
  /// The next generation, and the active timers in the order they started.
  timers: Mutex<(TimerGeneration, Vec<ActorTimer<T>>)>,
}

impl<T: Clone + Send + Sync + 'static> ActorTimers<T> {
  /// Creates the timers of the actor `self_ref`, sending through `scheduler`.
  pub(crate) fn new(self_ref: ClassicActorRef, scheduler: Arc<dyn Scheduler>) -> Self {
    let owner = NEXT_OWNER.fetch_add(1, Ordering::Relaxed);
    Self { owner, self_ref, scheduler, timers: Mutex::new((TimerGeneration::initial(), Vec::new())) }
  }

  fn start_timer(&self, key: TimerKey, msg: T, delay: Duration, repeat: Repeat) -> Result<(), ScheduleError> {
    let message_type = (&msg as &dyn Any)
      .downcast_ref::<ErasedTimerPayload>()
      .map_or_else(|| ErasedTimerPayload::unwrapped_type_id(&msg), ErasedTimerPayload::message_type_id);
    let (generation, replaced) = {
      let mut timers = self.timers.lock();
      let replaced = timers.1.iter().position(|timer| timer.key == key).map(|index| timers.1.remove(index));
      let (generation, next) = timers.0.allocate().expect("timer generation counter overflowed");
      timers.0 = next;
      timers.1.push(ActorTimer {
        key: key.clone(),
        msg: Arc::new(msg),
        repeat: !matches!(repeat, Repeat::Once),
        generation,
        task: None,
      });
      (generation, replaced)
    };
    if let Some(old_timer) = replaced {
      if let Some(old_task) = old_timer.task {
        old_task.cancel();
      }
    }
    let timer_msg = TimerMsg::new(key.clone(), generation, self.owner, message_type);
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
        let removed = {
          let mut timers = self.timers.lock();
          timers
            .1
            .iter()
            .position(|timer| timer.key == key && timer.generation == generation)
            .map(|index| timers.1.remove(index))
        };
        drop(removed);
        return Err(error);
      },
    };
    let (previous, cancel_now) = {
      let mut timers = self.timers.lock();
      if let Some(entry) = timers.1.iter_mut().find(|timer| timer.key == key && timer.generation == generation) {
        (entry.task.replace(task), None)
      } else {
        (None, Some(task))
      }
    };
    drop(previous);
    if let Some(task) = cancel_now {
      task.cancel();
    }
    Ok(())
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
    self.timers.lock().1.iter().any(|timer| timer.key == *key)
  }

  fn cancel(&self, key: &TimerKey) {
    let removed = {
      let mut timers = self.timers.lock();
      timers.1.iter().position(|timer| timer.key == *key).map(|index| timers.1.remove(index))
    };
    if let Some(timer) = removed {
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
    let mut timers = self.timers.lock();
    let index_opt = timers.1.iter().position(|timer| timer.key == *msg.key());
    let (active_generation, repeat) = match index_opt {
      | Some(index) => (timers.1[index].generation, timers.1[index].repeat),
      | None => (0, false),
    };
    let decision = TimerInterceptDecision::decide(self.owner, msg.owner(), active_generation, msg.generation(), repeat);
    // The message is cloned once the lock is released.
    let msg = match (decision, index_opt) {
      | (TimerInterceptDecision::DeliverAndKeep, Some(index)) => Arc::clone(&timers.1[index].msg),
      | (TimerInterceptDecision::DeliverAndRemove, Some(index)) => timers.1.remove(index).msg,
      | (TimerInterceptDecision::DropRemoved, _) | (_, None) => {
        drop(timers);
        if log.is_enabled(LogLevel::Debug) {
          log.log(
            LogLevel::Debug,
            &format!("Received timer [{}] that has been removed, discarding", msg.key()),
            None,
            None,
          );
        }
        return None;
      },
      | (TimerInterceptDecision::DropOldInstance, _) => {
        drop(timers);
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
      | (TimerInterceptDecision::DropOldGeneration { expected }, _) => {
        drop(timers);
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
    drop(timers);
    Some(Arc::try_unwrap(msg).unwrap_or_else(|shared| T::clone(&shared)))
  }

  fn cancel_every_timer(&self) {
    let mut cancelled = DropOneByOne(mem::take(&mut self.timers.lock().1));
    for timer in cancelled.iter_mut() {
      if let Some(task) = timer.task.take() {
        task.cancel();
      }
    }
  }
}
