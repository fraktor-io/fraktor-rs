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

//! The keyed timers of one owner, booked with a scheduler.

use alloc::collections::BTreeMap;
use core::{fmt, time::Duration};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    scheduler::{Cancellable, ScheduleError, Scheduler, TaskExecutor},
    ActorContext,
  },
  message::Message,
  sync::Arc,
};
use fraktor_remote_kernel_domain::timer::FiringVerdict;
use fraktor_remote_port::{RemoteTimerPort, TimerKey};

use super::{remote_timer_signal::Signal, RemoteTimerSignal};

/// Books the timers of an owner with the scheduler of its actor system, which sends the owner a
/// [`RemoteTimerSignal`] when one is due (`TimerGraphStageLogic`, `GraphStage.scala:1952-2104`).
///
/// A signal can wait in the mailbox of the owner while the owner cancels its timer or books the key
/// again. So the owner passes every signal to [`accept`](Self::accept) and acts only on the keys that
/// come back. Dropping the timers cancels all of them (`afterPostStop`).
pub struct SchedulerRemoteTimer {
  scheduler: Arc<dyn Scheduler>,
  executor: Arc<dyn TaskExecutor>,
  owner: ActorRef,
  active: BTreeMap<TimerKey, (u64, Arc<dyn Cancellable>)>,
  last_id: u64,
}

impl SchedulerRemoteTimer {
  /// The timers of `owner`. The tasks that send its signals run on `executor`.
  #[must_use]
  pub fn new(scheduler: Arc<dyn Scheduler>, executor: Arc<dyn TaskExecutor>, owner: ActorRef) -> Self {
    Self { scheduler, executor, owner, active: BTreeMap::new(), last_id: 0 }
  }

  /// The timers of the actor of `context`, on its own dispatcher.
  #[must_use]
  pub fn of(context: &ActorContext<'_>) -> Self {
    Self::new(context.scheduler(), context.dispatcher(), context.self_ref())
  }

  /// Takes a signal that reached the owner. Returns the key whose timer fires now, or `None` when the
  /// timer was cancelled or its key was booked again after the signal had been sent
  /// (`onInternalTimer`, `GraphStage.scala:1966-1976`).
  ///
  /// # Errors
  ///
  /// The [`ScheduleError`] with which the scheduler refused to book a timer. Pekko throws it out of
  /// `scheduleOnce`, so the stage fails; here, the owner decides when the signal arrives.
  pub fn accept(&mut self, signal: &RemoteTimerSignal) -> Result<Option<TimerKey>, ScheduleError> {
    let (key, id, repeating) = match &signal.0 {
      | Signal::Fired { key, id, repeating } => (*key, *id, *repeating),
      | Signal::Refused { error, .. } => return Err(error.clone()),
    };
    match FiringVerdict::of(self.active.get(&key).map(|(id, _)| *id), id, repeating) {
      | FiringVerdict::Stale => return Ok(None),
      | FiringVerdict::Last => drop(self.active.remove(&key)),
      | FiringVerdict::Repeats => {},
    }
    Ok(Some(key))
  }

  /// Whether `key` has a timer: it was booked, not cancelled, and did not fire for the last time
  /// (`isTimerActive`, `GraphStage.scala:2102`).
  #[must_use]
  pub fn is_active(&self, key: TimerKey) -> bool {
    self.active.contains_key(&key)
  }

  fn book(
    &mut self,
    key: TimerKey,
    repeating: bool,
    schedule: impl FnOnce(&Self, Message) -> Result<Arc<dyn Cancellable>, ScheduleError>,
  ) {
    self.cancel(key);
    self.last_id += 1;
    let id = self.last_id;
    match schedule(self, Message::new(RemoteTimerSignal(Signal::Fired { key, id, repeating }))) {
      | Ok(task) => drop(self.active.insert(key, (id, task))),
      | Err(error) => {
        self.owner.tell(RemoteTimerSignal(Signal::Refused { key, error }), self.owner.no_sender());
      },
    }
  }
}

impl RemoteTimerPort for SchedulerRemoteTimer {
  fn schedule_once(&mut self, key: TimerKey, delay: Duration) {
    self.book(key, false, |timers, signal| {
      let (owner, executor) = (timers.owner.clone(), Arc::clone(&timers.executor));
      timers.scheduler.schedule_once_message(delay, owner, signal, timers.owner.no_sender(), executor)
    });
  }

  fn schedule_with_fixed_delay(&mut self, key: TimerKey, interval: Duration) {
    self.book(key, true, |timers, signal| {
      let (owner, executor) = (timers.owner.clone(), Arc::clone(&timers.executor));
      let sender = timers.owner.no_sender();
      timers.scheduler.schedule_with_fixed_delay_message(interval, interval, owner, signal, sender, executor)
    });
  }

  fn cancel(&mut self, key: TimerKey) {
    if let Some((_, task)) = self.active.remove(&key) {
      task.cancel();
    }
  }
}

impl Drop for SchedulerRemoteTimer {
  fn drop(&mut self) {
    for (_, task) in self.active.values() {
      task.cancel();
    }
  }
}

impl fmt::Debug for SchedulerRemoteTimer {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("SchedulerRemoteTimer").field("active", &self.active.keys()).finish_non_exhaustive()
  }
}
