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
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Gives each router deadline a task of its own on the scheduler (#2409).
//!
//! Pekko books one for the ask of each scatter-gather routee
//! (`AskSupport.scala:727-741`), and one for `within` and for each interval of
//! tail chopping (`TailChopping.scala:91-106`). The expiry of an ask runs on the
//! scheduler's thread, and those of tail chopping on the dispatcher of the
//! router. A system does the same when its default dispatcher has threads or a
//! scheduler was given to it.

use alloc::boxed::Box;

use core::time::Duration;

use portable_atomic::Ordering;

use super::ScatterGatherTimeout;
use crate::kernel::actor::actor_system::configuration::check_max_delay;
use crate::kernel::actor::scheduler::{
  InlineTaskExecutor, LightArrayRevolverScheduler, ScheduleError, Scheduler, SchedulerTask, TaskExecutor,
};
use crate::kernel::execution_host::{catch_unwind, describe_panic_payload};
use crate::kernel::executor::executor_value::SharedTables;
use crate::kernel::executor::ScatterGatherTimeoutKey;
use crate::kernel::sync::{Arc, Weak};

#[cfg(test)]
#[path = "router_deadline_task_test.rs"]
mod tests;

impl SharedTables {
  /// Returns whether the default dispatcher has threads, so that the system
  /// goes on though nobody drives it.
  pub(crate) fn runs_on_threads(&self) -> bool {
    self.manual.pool().is_some_and(|pool| pool.has_default_executor())
  }

  /// Returns the scheduler that holds a task for each router deadline, unless
  /// the executor's table keeps them.
  pub(super) fn router_deadline_scheduler(&self) -> Option<Arc<dyn Scheduler>> {
    self
      .custom_scheduler
      .clone()
      .or_else(|| self.runs_on_threads().then(|| LightArrayRevolverScheduler::as_scheduler_arc(&self.scheduler)))
  }

  /// Refuses a delay that the wheel cannot count, as `checkMaxDelay` does
  /// (`LightArrayRevolverScheduler.scala:248-253`). A scheduler that was given
  /// to the system judges its delays itself.
  pub(crate) fn check_router_delay(&self, delay: Duration) -> Result<(), ScheduleError> {
    if self.custom_scheduler.is_some() {
      return Ok(());
    }
    let tick_duration = self.inner.with(|state| state.scheduler_tick_duration);
    check_max_delay(tick_duration, delay).map_err(ScheduleError::DelayTooLong)
  }

  /// Keeps `expire` under a new key and books its task on `scheduler`.
  ///
  /// The task may come before the handle is stored; it is cancelled then, which
  /// does nothing.
  pub(super) fn schedule_router_deadline(
    &self,
    within: Duration,
    context: Option<&Arc<dyn TaskExecutor>>,
    expire: ScatterGatherTimeout,
    scheduler: &Arc<dyn Scheduler>,
  ) -> Result<ScatterGatherTimeoutKey, Option<ScheduleError>> {
    let kept = self.inner.with(move |state| {
      if self.routes_closed.load(Ordering::Acquire) {
        return Err(expire);
      }
      state.timer_seq += 1;
      let key = ScatterGatherTimeoutKey::new(state.timer_seq);
      let replaced = state.scheduled_router_deadlines.insert(key, (Some(expire), None));
      Ok((key, replaced))
    });
    let key = match kept {
      | Ok((key, replaced)) => {
        drop(replaced);
        key
      },
      | Err(expire) => {
        drop(expire);
        return Err(None);
      },
    };
    let task = RouterDeadlineTask { shared: self.self_shared(), key, context: context.cloned() };
    let task: Arc<dyn SchedulerTask> = Arc::from(Box::new(task) as Box<dyn SchedulerTask>);
    let inline: Arc<dyn TaskExecutor> = Arc::from(Box::new(InlineTaskExecutor::new()) as Box<dyn TaskExecutor>);
    match scheduler.schedule_once(within, task, inline) {
      | Ok(booked) => {
        let unused = self.inner.with(|state| match state.scheduled_router_deadlines.get_mut(&key) {
          | Some(entry) => entry.1.replace(booked),
          | None => Some(booked),
        });
        if let Some(unused) = unused {
          unused.cancel();
        }
        Ok(key)
      },
      | Err(error) => {
        drop(self.take_scheduled_router_deadline(key));
        Err(Some(error))
      },
    }
  }

  /// Ends the deadline of `key` without its expiry and cancels its task.
  /// Returns false when it has no task on the scheduler or has ended.
  pub(super) fn cancel_scheduled_router_deadline(&self, key: ScatterGatherTimeoutKey) -> bool {
    let entry = self.inner.with(|state| state.scheduled_router_deadlines.remove(&key));
    let Some((expire, booked)) = entry else {
      return false;
    };
    if let Some(booked) = booked {
      booked.cancel();
    }
    drop(expire);
    true
  }

  fn take_scheduled_router_deadline(&self, key: ScatterGatherTimeoutKey) -> Option<ScatterGatherTimeout> {
    let (expire, booked) = self.inner.with(|state| state.scheduled_router_deadlines.remove(&key))?;
    drop(booked);
    expire
  }

  /// Runs the expiry of `key`, unless its deadline has ended.
  fn expire_router_deadline(&self, key: ScatterGatherTimeoutKey) {
    if let Some(expire) = self.take_scheduled_router_deadline(key) {
      expire();
    }
  }
}

/// Runs the expiry of `key` on `context`, or on the thread of the scheduler
/// when there is none.
struct RouterDeadlineTask {
  shared: Weak<SharedTables>,
  key: ScatterGatherTimeoutKey,
  context: Option<Arc<dyn TaskExecutor>>,
}

impl SchedulerTask for RouterDeadlineTask {
  /// A deadline whose task the context refuses is reported there and lost
  /// (`LightArrayRevolverScheduler.scala:403-413`). The refusal does not reach
  /// the scheduler, whose thread it would end on a boundary without a failure
  /// catcher.
  fn run(&self) {
    let key = self.key;
    let Some(context) = &self.context else {
      if let Some(shared) = self.shared.upgrade() {
        shared.expire_router_deadline(key);
      }
      return;
    };
    let shared = self.shared.clone();
    let expiry = Box::new(move || {
      if let Some(shared) = shared.upgrade() {
        shared.expire_router_deadline(key);
      }
    });
    if let Err(refusal) = catch_unwind(|| context.execute(expiry)) {
      drop(self.shared.upgrade().and_then(|shared| shared.take_scheduled_router_deadline(key)));
      let (cause_type, message) = describe_panic_payload(refusal.as_ref());
      context.report_failure_with_cause(message.as_deref(), cause_type, Some(refusal));
    }
  }
}
