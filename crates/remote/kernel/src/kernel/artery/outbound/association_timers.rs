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

//! The idle timer and the quarantine timer of an association (`Association.scala:205-207`, `649-692`, `749-752`).

use core::time::Duration;

use fraktor_actor_kernel::kernel::{
  actor::scheduler::{Cancellable, FnSchedulerTask, Scheduler, TaskExecutor},
  sync::{Arc, SpinLockFactory},
};
use fraktor_actor_port::sync::LockFactory;
use fraktor_stream_kernel::kernel::sync::Weak;

use super::TimedAssociation;
use crate::kernel::sync::LockCell;

/// Whose timers run, and on which scheduler.
#[derive(Clone)]
struct TimerHost {
  scheduler: Arc<dyn Scheduler>,
  association: Weak<dyn TimedAssociation>,
}

#[derive(Default)]
struct Booked {
  host: Option<TimerHost>,
  idle: Option<Arc<dyn Cancellable>>,
  quarantined: Option<Arc<dyn Cancellable>>,
}

/// The timers of the outbound streams. Without a scheduler they never run.
pub(crate) struct AssociationTimers {
  booked: LockCell<Booked>,
}

impl AssociationTimers {
  pub(crate) fn new() -> Self {
    Self { booked: LockCell::new(SpinLockFactory.new_lock(), Booked::default()) }
  }

  pub(crate) fn attach(&self, scheduler: Arc<dyn Scheduler>, association: Weak<dyn TimedAssociation>) {
    let host = TimerHost { scheduler, association };
    let previous = self.booked.with(|booked| booked.host.replace(host));
    drop(previous);
  }

  /// Books `tick` for every `delay` after `initial_delay`, unless it is booked already (`setupIdleTimer`).
  pub(crate) fn book_idle(
    &self,
    (initial_delay, delay): (Duration, Duration),
    tick: impl Fn(&dyn TimedAssociation) + Send + Sync + 'static,
    executor: &Arc<dyn TaskExecutor>,
  ) {
    let host = self.booked.with(|booked| booked.host.clone().filter(|_| booked.idle.is_none()));
    let Some(TimerHost { scheduler, association }) = host else { return };
    let task = FnSchedulerTask::new(move || {
      if let Some(association) = association.upgrade() {
        tick(&*association);
      }
    });
    // A scheduler that has closed goes with its system, and nothing is left to stop.
    let Ok(task) = scheduler.schedule_with_fixed_delay(initial_delay, delay, Arc::new(task), Arc::clone(executor))
    else {
      return;
    };
    let extra = self.booked.with(|booked| if booked.idle.is_some() { Some(task) } else { booked.idle.replace(task) });
    // Another thread did the same thing and won.
    cancel(extra);
  }

  /// Books `stop` once after `delay`, in place of the one that is booked (`setupStopQuarantinedTimer`).
  pub(crate) fn book_quarantined(
    &self,
    delay: Duration,
    stop: impl Fn(&dyn TimedAssociation) + Send + Sync + 'static,
    executor: &Arc<dyn TaskExecutor>,
  ) {
    self.cancel_quarantined();
    let Some(TimerHost { scheduler, association }) = self.booked.with(|booked| booked.host.clone()) else { return };
    let task = FnSchedulerTask::new(move || {
      if let Some(association) = association.upgrade() {
        stop(&*association);
      }
    });
    let Ok(task) = scheduler.schedule_once(delay, Arc::new(task), Arc::clone(executor)) else { return };
    cancel(self.booked.with(|booked| booked.quarantined.replace(task)));
  }

  pub(crate) fn cancel_quarantined(&self) {
    cancel(self.booked.with(|booked| booked.quarantined.take()));
  }

  pub(crate) fn cancel_idle(&self) {
    cancel(self.booked.with(|booked| booked.idle.take()));
  }

  /// `cancelAllTimers` (`Association.scala:749-752`).
  pub(crate) fn cancel_all(&self) {
    self.cancel_idle();
    self.cancel_quarantined();
  }
}

fn cancel(task: Option<Arc<dyn Cancellable>>) {
  if let Some(task) = task {
    task.cancel();
  }
}
