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

#[cfg(feature = "blocking-api")]
use alloc::string::String;
use alloc::{boxed::Box, vec::Vec};
use core::{mem, time::Duration};

use portable_atomic::Ordering;

#[cfg(feature = "blocking-api")]
use super::system_bound_deadline::SystemBoundDeadline;
use crate::kernel::actor::scheduler::{InlineTaskExecutor, ScheduleError, Scheduler, SchedulerTask, TaskExecutor};
use crate::kernel::executor::executor_value::{ExecutorState, SharedTables};
use crate::kernel::executor::ScatterGatherTimeoutKey;
use crate::kernel::sync::{Arc, Weak};
#[cfg(feature = "blocking-api")]
use fraktor_actor_port::supervision::FailureCatcher;

/// Expiry callback registered for a scatter-gather temporary reply address.
pub(in super::super) type ScatterGatherTimeout = Box<dyn FnOnce() + Send>;

/// Minimum table length before registering a system-bound deadline prunes gone
/// entries.
#[cfg(feature = "blocking-api")]
pub(in super::super) const SYSTEM_BOUND_PRUNE_MIN: usize = 16;

impl ExecutorState {
  pub(in super::super) fn rebase_scatter_gather_timeouts(&mut self, previous_now: Duration, installed_now: Duration) {
    for ((deadline, key), expire) in mem::take(&mut self.scatter_gather_timeouts) {
      let remaining = deadline.saturating_sub(previous_now);
      let deadline = installed_now.saturating_add(remaining);
      self.scatter_gather_timeout_deadlines.insert(key, deadline);
      self.timer_floor.lower(deadline);
      self.scatter_gather_timeouts.insert((deadline, key), expire);
    }
  }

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
  pub(crate) fn arm_scatter_gather_timeout(
    &self,
    within: Duration,
    expire: ScatterGatherTimeout,
  ) -> Result<ScatterGatherTimeoutKey, Option<ScheduleError>> {
    if let Some(scheduler) = &self.custom_scheduler {
      return self.arm_scatter_gather_timeout_with_custom_scheduler(within, expire, scheduler);
    }
    let mut expire = expire;
    while !self.routes_closed.load(Ordering::Acquire) {
      let (clock, generation) = self.clock_sample();
      let Some(now) = self.clock_now(clock.as_deref()) else {
        return Err(None);
      };
      let deadline = now.saturating_add(within);
      let armed = self.inner.with(move |state| {
        if state.clock_generation != generation || self.routes_closed.load(Ordering::Acquire) {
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
          expire = refused;
          continue;
        },
      };
      drop(dropped);
      if let Some(arrivals) = &self.arrivals {
        arrivals.notify();
      }
      return Ok(key);
    }
    Err(None)
  }

  /// Registers `deadline` to end with this system.
  ///
  /// # Errors
  ///
  /// A system that has already terminated keeps nothing and refuses the
  /// deadline with [`ScheduleError::SchedulerShutDown`], as Pekko's
  /// `scheduleOnce` throws on a scheduler that has stopped
  /// (`LightArrayRevolverScheduler.scala` L180-186, L225-238).
  #[cfg(feature = "blocking-api")]
  pub(crate) fn register_system_bound_deadline(
    &self,
    deadline: Box<dyn SystemBoundDeadline>,
  ) -> Result<(), ScheduleError> {
    let registered = self.inner.with(|state| {
      if self.routes_closed.load(Ordering::Acquire) {
        return Err(deadline);
      }
      let mut forgotten = Vec::new();
      if state.system_bound_deadlines.len() >= state.system_bound_prune_at {
        let (gone, kept): (Vec<_>, Vec<_>) =
          mem::take(&mut state.system_bound_deadlines).into_iter().partition(|d| d.is_gone());
        state.system_bound_deadlines.extend(kept);
        forgotten = gone;
        state.system_bound_prune_at = (state.system_bound_deadlines.len() * 2).max(SYSTEM_BOUND_PRUNE_MIN);
      }
      state.system_bound_deadlines.push(deadline);
      Ok(forgotten)
    });
    match registered {
      | Ok(forgotten) => {
        drop(forgotten);
        Ok(())
      },
      | Err(refused) => {
        drop(refused);
        Err(ScheduleError::SchedulerShutDown(String::from("cannot enqueue after timer shutdown")))
      },
    }
  }

  /// Ends the deadlines registered to end with this system, outside the
  /// executor's lock and under `catcher`, and adds the expiries of the due
  /// ones to `due` for the caller to run once every deadline is judged.
  #[cfg(feature = "blocking-api")]
  fn judge_system_bound_deadlines(
    &self,
    mut due: Vec<ScatterGatherTimeout>,
    catcher: Option<&dyn FailureCatcher>,
  ) -> Vec<ScatterGatherTimeout> {
    let bound = self.inner.with(|state| mem::take(&mut state.system_bound_deadlines));
    for deadline in &bound {
      let mut judge = || due.extend(deadline.end_with_system());
      match catcher {
        | Some(catcher) => drop(catcher.run(&mut judge)),
        | None => judge(),
      }
    }
    drop(bound);
    due
  }

  /// Cancels an unexpired deadline. Fires an overdue timeout and returns false.
  /// A deadline the system's termination discarded is cancelled too.
  pub(crate) fn cancel_scatter_gather_timeout(&self, key: ScatterGatherTimeoutKey) -> bool {
    if self.custom_scheduler.is_some() {
      let removed = self.inner.with(|state| {
        if state.discarded_scatter_gather_timeouts.remove(&key) {
          return Some(None);
        }
        state.custom_scatter_gather_timeouts.remove(&key).map(Some)
      });
      return match removed {
        | Some(Some((expire, Some(handle)))) => {
          if handle.cancel() {
            drop(expire);
            true
          } else {
            if let Some(expire) = expire {
              expire();
            }
            false
          }
        },
        | Some(Some((expire, None))) => {
          drop(expire);
          true
        },
        | Some(None) => true,
        | None => false,
      };
    }
    loop {
      let (clock, generation) = self.clock_sample();
      let Some(now) = self.clock_now(clock.as_deref()) else {
        // Without a clock no armed deadline can be judged, but a discarded
        // one is cancelled all the same.
        return self.inner.with(|state| state.discarded_scatter_gather_timeouts.remove(&key));
      };
      let removed = self.inner.with(|state| {
        // Checked in the same section as the armed deadlines, so a
        // termination that discards the deadline meanwhile is seen here.
        if state.discarded_scatter_gather_timeouts.remove(&key) {
          return Ok(Some(None));
        }
        if state.clock_generation != generation {
          return Err(());
        }
        let Some(&deadline) = state.scatter_gather_timeout_deadlines.get(&key) else {
          return Ok(None);
        };
        Ok(state.remove_scatter_gather_timeout((deadline, key)).map(|expire| Some((deadline, expire))))
      });
      let Ok(removed) = removed else {
        continue;
      };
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
      return true;
    }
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
    let (mut due, discarded, pending_custom) = self.inner.with(|state| {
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
      let pending_custom = mem::take(&mut state.custom_scatter_gather_timeouts);
      (due, discarded, pending_custom)
    });
    drop(discarded);
    let mut discarded_keys = Vec::new();
    for (key, (expire, handle)) in pending_custom {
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
    #[cfg(feature = "blocking-api")]
    let due = self.judge_system_bound_deadlines(due, catcher);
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

  fn arm_scatter_gather_timeout_with_custom_scheduler(
    &self,
    within: Duration,
    expire: ScatterGatherTimeout,
    scheduler: &Arc<dyn Scheduler>,
  ) -> Result<ScatterGatherTimeoutKey, Option<ScheduleError>> {
    let armed = self.inner.with(move |state| {
      if self.routes_closed.load(Ordering::Acquire) {
        return Err(expire);
      }
      state.timer_seq += 1;
      let key = ScatterGatherTimeoutKey::new(state.timer_seq);
      let prev = state.custom_scatter_gather_timeouts.insert(key, (Some(expire), None));
      Ok((key, state.self_shared.clone(), prev))
    });
    let (key, shared, prev) = match armed {
      | Ok(armed) => armed,
      | Err(expire) => {
        drop(expire);
        return Err(None);
      },
    };
    if let Some((old_expire, old_handle)) = prev {
      if let Some(handle) = old_handle {
        handle.cancel();
      }
      drop(old_expire);
    }
    let task: Arc<dyn SchedulerTask> =
      Arc::from(Box::new(ScatterGatherSchedulerTask { shared, key }) as Box<dyn SchedulerTask>);
    // Pekko fails the promise and pipes it to the sender on the scheduler's
    // thread, through `ExecutionContext.parasitic` (`AskSupport.scala:727-728`,
    // `ScatterGatherFirstCompleted.scala:60`).
    let parasitic: Arc<dyn TaskExecutor> = Arc::from(Box::new(InlineTaskExecutor::new()) as Box<dyn TaskExecutor>);
    match scheduler.schedule_once(within, task, parasitic) {
      | Ok(cancellable) => {
        let stale = self.inner.with(|state| match state.custom_scatter_gather_timeouts.get_mut(&key) {
          | Some(entry) => entry.1.replace(cancellable),
          | None => Some(cancellable),
        });
        if let Some(stale) = stale {
          stale.cancel();
        }
        Ok(key)
      },
      | Err(error) => {
        if let Some((expire, handle)) = self.inner.with(|s| s.custom_scatter_gather_timeouts.remove(&key)) {
          if let Some(handle) = handle {
            handle.cancel();
          }
          drop(expire);
        }
        Err(Some(error))
      },
    }
  }

  fn fire_scheduled_scatter_gather_timeout(&self, key: ScatterGatherTimeoutKey) {
    let removed = self.inner.with(|state| state.custom_scatter_gather_timeouts.remove(&key));
    if let Some((expire, handle)) = removed {
      drop(handle);
      if let Some(expire) = expire {
        expire();
      }
    }
  }
}

struct ScatterGatherSchedulerTask {
  shared: Weak<SharedTables>,
  key: ScatterGatherTimeoutKey,
}

impl SchedulerTask for ScatterGatherSchedulerTask {
  fn run(&self) {
    if let Some(shared) = self.shared.upgrade() {
      shared.fire_scheduled_scatter_gather_timeout(self.key);
    }
  }
}
