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

//! The deadlines of temporary reply addresses and of tail chopping in
//! [`SharedTables`].

use alloc::{boxed::Box, vec::Vec};
use core::{mem, time::Duration};

use crate::kernel::actor::scheduler::{ScheduleError, TaskExecutor};
use crate::kernel::drop_one_by_one::DropOneByOne;
use crate::kernel::executor::executor_value::SharedTables;
use crate::kernel::executor::ScatterGatherTimeoutKey;
use crate::kernel::sync::Arc;

/// Expiry callback of a router deadline.
pub(in super::super) type ScatterGatherTimeout = Box<dyn FnOnce() + Send>;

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
  /// A system without a clock takes no deadline, because it would never come.
  ///
  /// # Errors
  ///
  /// Refuses a deadline further away than the scheduler accepts, as
  /// `LightArrayRevolverScheduler.scala:248-253` does, and any deadline of a
  /// system that has terminated.
  pub(crate) fn arm_router_deadline(
    &self,
    within: Duration,
    context: Option<&Arc<dyn TaskExecutor>>,
    expire: ScatterGatherTimeout,
  ) -> Result<ScatterGatherTimeoutKey, Option<ScheduleError>> {
    if self.scheduler.supplied().is_none() && self.now_opt().is_none() {
      return Err(None);
    }
    self.schedule_router_deadline(within, context, expire)
  }

  /// Cancels a deadline, which can be cancelled until its expiry runs, as a
  /// promise takes a reply until then (`AskSupport.scala:615-630`).
  /// A deadline the system's termination discarded is cancelled too.
  pub(crate) fn cancel_scatter_gather_timeout(&self, key: ScatterGatherTimeoutKey) -> bool {
    self.cancel_scheduled_router_deadline(key)
      || self.inner.with(|state| state.discarded_scatter_gather_timeouts.remove(&key))
  }

  /// Ends every pending router deadline when the system terminates.
  ///
  /// A deadline whose expiry its scheduler has handed over runs. Any other one,
  /// due or not, is discarded, as the scheduler's close runs none
  /// (`LightArrayRevolverScheduler.scala:188-210`). It is remembered as
  /// cancelled so a later reply or stop can close its reply address cleanly.
  /// Expiries run outside the executor's lock under `catcher`.
  pub(in super::super) fn end_reply_deadlines_at_termination(&self) {
    let catcher = self.failure_catcher();
    // A reply that comes meanwhile finds its key in one table or the other.
    let pending = self.inner.with(|state| {
      let pending = mem::take(&mut state.scheduled_router_deadlines);
      state.discarded_scatter_gather_timeouts.extend(pending.keys().copied());
      pending
    });
    let mut handed_over = Vec::new();
    for (key, (expire, handle)) in pending {
      let cancelled = handle.is_none_or(|handle| handle.cancel());
      if !cancelled && self.inner.with(|state| state.discarded_scatter_gather_timeouts.remove(&key)) {
        handed_over.extend(expire);
      } else {
        drop(expire);
      }
    }
    for expire in handed_over {
      let mut expire = Some(expire);
      let mut run = || {
        if let Some(expire) = expire.take() {
          expire();
        }
      };
      match catcher {
        // Nobody hears of an expiry that fails at the end, and the others still run.
        | Some(catcher) => drop(DropOneByOne(Some(catcher.run(&mut run)))),
        | None => run(),
      }
    }
  }
}
