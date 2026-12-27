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

//! Record the remote watcher's reservations on the real actor system wheel.

use std::{
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Mutex,
  },
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    scheduler::{AlreadyCancelled, Cancellable, ScheduleError, Scheduler, SchedulerTask, TaskExecutor},
  },
  message::Message,
};
use fraktor_remote_kernel::kernel::remote_watcher::{ExpectedFirstHeartbeat, HeartbeatTick, ReapUnreachableTick};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Fault {
  LoseHeartbeatCancellation,
  LoseReaperCancellation,
  CancelGraceTimer,
  SkipGraceTimer,
  PermitUnsafeWatch,
}

type Reservation = Result<Arc<dyn Cancellable>, ScheduleError>;

/// All timing and dispatch remains on the wheel. Only the two fault cases intercept a reservation.
pub(super) struct WatchScheduler {
  inner: Arc<dyn Scheduler>,
  fault: Option<Fault>,
  repeating: Mutex<Vec<Arc<dyn Cancellable>>>,
  grace: AtomicUsize,
}

impl WatchScheduler {
  pub(super) fn new(inner: Arc<dyn Scheduler>, fault: Option<Fault>) -> Self {
    Self { inner, fault, repeating: Mutex::default(), grace: AtomicUsize::new(0) }
  }

  pub(super) fn periodic(&self, running: bool) -> usize {
    self.repeating.lock().unwrap().iter().filter(|task| running || !task.is_cancelled()).count()
  }

  pub(super) fn timers(&self) -> usize {
    self.grace.load(Ordering::SeqCst)
  }
}

impl Scheduler for WatchScheduler {
  fn schedule_once(
    &self,
    delay: Duration,
    task: Arc<dyn SchedulerTask>,
    executor: Arc<dyn TaskExecutor>,
  ) -> Reservation {
    self.inner.schedule_once(delay, task, executor)
  }

  fn schedule_at_fixed_rate(
    &self,
    first: Duration,
    period: Duration,
    task: Arc<dyn SchedulerTask>,
    executor: Arc<dyn TaskExecutor>,
  ) -> Reservation {
    self.inner.schedule_at_fixed_rate(first, period, task, executor)
  }

  fn schedule_with_fixed_delay(
    &self,
    first: Duration,
    period: Duration,
    task: Arc<dyn SchedulerTask>,
    executor: Arc<dyn TaskExecutor>,
  ) -> Reservation {
    self.inner.schedule_with_fixed_delay(first, period, task, executor)
  }

  fn schedule_with_fixed_delay_message(
    &self,
    first: Duration,
    period: Duration,
    receiver: ActorRef,
    message: Message,
    sender: ActorRef,
    executor: Arc<dyn TaskExecutor>,
  ) -> Reservation {
    let beat = message.is::<HeartbeatTick>();
    let reaper = message.is::<ReapUnreachableTick>();
    let mut handle =
      self.inner.schedule_with_fixed_delay_message(first, period, receiver, message, sender, executor)?;
    if (beat && self.fault == Some(Fault::LoseHeartbeatCancellation))
      || (reaper && self.fault == Some(Fault::LoseReaperCancellation))
    {
      // Disconnect the cancellation handle. The real reservation will send to a stopped mailbox.
      handle = Arc::new(AlreadyCancelled::new());
    }
    if beat || reaper {
      self.repeating.lock().unwrap().push(handle.clone());
    }
    Ok(handle)
  }

  fn schedule_once_message(
    &self,
    delay: Duration,
    receiver: ActorRef,
    message: Message,
    sender: ActorRef,
    executor: Arc<dyn TaskExecutor>,
  ) -> Reservation {
    let grace = message.is::<ExpectedFirstHeartbeat>();
    if grace {
      if self.fault == Some(Fault::SkipGraceTimer) {
        return Ok(Arc::new(AlreadyCancelled::new()));
      }
      self.grace.fetch_add(1, Ordering::SeqCst);
    }
    let handle = self.inner.schedule_once_message(delay, receiver, message, sender, executor)?;
    if grace && self.fault == Some(Fault::CancelGraceTimer) {
      handle.cancel();
    }
    Ok(handle)
  }

  fn max_frequency(&self) -> f64 {
    self.inner.max_frequency()
  }
}
