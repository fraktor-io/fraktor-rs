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

//! Temporary reply-address deadline and scatter-gather timeout management for
//! [`SharedTables`].

use alloc::{boxed::Box, vec::Vec};
use core::{mem, time::Duration};

use portable_atomic::Ordering;

use crate::kernel::actor::scheduler::{ScheduleError, TaskExecutor};
use crate::kernel::executor::executor_value::{ExecutorState, SharedTables};
use crate::kernel::executor::ScatterGatherTimeoutKey;
use crate::kernel::sync::Arc;

/// Expiry callback registered for a scatter-gather temporary reply address.
pub(in super::super) type ScatterGatherTimeout = Box<dyn FnOnce() + Send>;

impl ExecutorState {
  pub(in super::super) fn remove_scatter_gather_timeout(
    &mut self,
    key: (Duration, ScatterGatherTimeoutKey),
  ) -> Option<ScatterGatherTimeout> {
    let expire = self.scatter_gather_timeouts.remove(&key)?;
    self.scatter_gather_timeout_deadlines.remove(&key.1);
    Some(expire)
  }
}

impl SharedTables {
  /// Sets the deadline of a scatter-gather ask, whose expiry runs on the
  /// scheduler's thread (`ExecutionContext.parasitic`, `AskSupport.scala:727`).
  pub(crate) fn arm_scatter_gather_timeout(
    &self,
    within: Duration,
    expire: ScatterGatherTimeout,
  ) -> Result<ScatterGatherTimeoutKey, Option<ScheduleError>> {
    self.arm_router_deadline(within, None, expire)
  }

  /// Sets a deadline whose expiry runs on `context`, or on the scheduler's
  /// thread when there is none.
  ///
  /// A system without threads for its default dispatcher keeps the deadline in
  /// the executor's table instead and runs the expiry when it is driven
  /// (`docs/pekko-differences/2635-router-deadlines-driven-by-hand.yaml`).
  ///
  /// # Errors
  ///
  /// Refuses a deadline further away than the scheduler accepts, as
  /// `LightArrayRevolverScheduler.scala:248-253` does, and any deadline of a
  /// system that has terminated, or whose executor has no clock because only a
  /// scheduler of its own let it start.
  pub(crate) fn arm_router_deadline(
    &self,
    within: Duration,
    context: Option<&Arc<dyn TaskExecutor>>,
    expire: ScatterGatherTimeout,
  ) -> Result<ScatterGatherTimeoutKey, Option<ScheduleError>> {
    if let Some(scheduler) = self.router_deadline_scheduler() {
      return self.schedule_router_deadline(within, context, expire, &scheduler);
    }
    self.check_router_delay(within).map_err(Some)?;
    if self.routes_closed.load(Ordering::Acquire) {
      return Err(None);
    }
    let Some(now) = self.now_opt() else {
      return Err(None);
    };
    let deadline = now.saturating_add(within);
    let armed = self.inner.with(move |state| {
      if self.routes_closed.load(Ordering::Acquire) {
        return Err(expire);
      }
      state.timer_seq += 1;
      let key = ScatterGatherTimeoutKey::new(state.timer_seq);
      state.scatter_gather_timeout_deadlines.insert(key, deadline);
      state.timer_floor.lower(deadline);
      let dropped = state.scatter_gather_timeouts.insert((deadline, key), expire);
      Ok((key, dropped))
    });
    let (key, dropped) = match armed {
      | Ok(armed) => armed,
      | Err(refused) => {
        drop(refused);
        return Err(None);
      },
    };
    drop(dropped);
    if let Some(arrivals) = &self.arrivals {
      arrivals.notify();
    }
    Ok(key)
  }

  /// Cancels a deadline. One that has a task on the scheduler can be cancelled
  /// until its expiry runs, as a promise takes a reply until then
  /// (`AskSupport.scala:615-630`). One of the executor's table that is overdue
  /// fires and returns false.
  /// A deadline the system's termination discarded is cancelled too.
  pub(crate) fn cancel_scatter_gather_timeout(&self, key: ScatterGatherTimeoutKey) -> bool {
    if self.cancel_scheduled_router_deadline(key) {
      return true;
    }
    let Some(now) = self.now_opt() else {
      // Without a clock no armed deadline can be judged, but a discarded
      // one is cancelled all the same.
      return self.inner.with(|state| state.discarded_scatter_gather_timeouts.remove(&key));
    };
    let removed = self.inner.with(|state| {
      // Checked in the same section as the armed deadlines, so a
      // termination that discards the deadline meanwhile is seen here.
      if state.discarded_scatter_gather_timeouts.remove(&key) {
        return Some(None);
      }
      let &deadline = state.scatter_gather_timeout_deadlines.get(&key)?;
      state.remove_scatter_gather_timeout((deadline, key)).map(|expire| Some((deadline, expire)))
    });
    let Some(armed) = removed else {
      return false;
    };
    let Some((deadline, expire)) = armed else {
      return true;
    };
    if deadline <= now {
      expire();
      return false;
    }
    drop(expire);
    true
  }

  /// Ends every pending scatter-gather timeout when the system terminates.
  ///
  /// A deadline that was already due when the termination began runs; one that
  /// was not due is discarded and remembered as cancelled so a later reply or
  /// stop can close its reply address cleanly. The clock is sampled once so
  /// time spent inside an expiry does not make a later deadline due. Expiries
  /// run outside the executor's lock under `catcher`.
  pub(in super::super) fn end_reply_deadlines_at_termination(&self) {
    let pending = self.inner.with(|state| !state.scatter_gather_timeouts.is_empty());
    let now = if pending { self.now_opt() } else { None };
    let catcher = self.failure_catcher();
    let (mut due, discarded, pending_scheduled) = self.inner.with(|state| {
      state.scatter_gather_timeout_deadlines.clear();
      let mut due = Vec::new();
      let mut discarded = Vec::new();
      for ((deadline, key), expire) in mem::take(&mut state.scatter_gather_timeouts) {
        if now.is_some_and(|now| deadline <= now) {
          due.push(expire);
        } else {
          state.discarded_scatter_gather_timeouts.insert(key);
          discarded.push(expire);
        }
      }
      let pending_scheduled = mem::take(&mut state.scheduled_router_deadlines);
      (due, discarded, pending_scheduled)
    });
    drop(discarded);
    let mut discarded_keys = Vec::new();
    for (key, (expire, handle)) in pending_scheduled {
      if handle.is_some_and(|handle| !handle.cancel()) {
        if let Some(expire) = expire {
          due.push(expire);
        }
      } else {
        discarded_keys.push(key);
        drop(expire);
      }
    }
    if !discarded_keys.is_empty() {
      self.inner.with(|state| state.discarded_scatter_gather_timeouts.extend(discarded_keys));
    }
    for expire in due {
      let mut expire = Some(expire);
      let mut run = || {
        if let Some(expire) = expire.take() {
          expire();
        }
      };
      match catcher {
        | Some(catcher) => drop(catcher.run(&mut run)),
        | None => run(),
      }
    }
  }
}
