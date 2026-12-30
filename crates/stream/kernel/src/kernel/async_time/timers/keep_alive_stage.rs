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

//! Keep-alive operator (`Timers.IdleInject`, `Timers.scala:238-305`).

use alloc::{boxed::Box, vec};
use core::time::Duration;

use fraktor_stream_domain::async_time::{IdleDeadline, KeepAliveDecision};

use crate::kernel::{
  async_time::{protocol_failure, SharedClock, StageTimerRegistry, StageTimers, TimerHandler, TimerKey},
  error::StreamError,
  shape::{InletId, OutletId},
  stage::{InHandler, OutHandler, StageContext, StageLogic},
  sync::{Arc, LockCell},
};

type InjectFn<T> = Arc<dyn Fn() -> T + Send + Sync>;

const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);

/// The deadline and the injection function shared by the handlers. The function is taken
/// out of the cell before it runs, so it never runs under the lock.
struct KeepAliveShared<T> {
  deadline: IdleDeadline,
  inject: Option<InjectFn<T>>,
}

struct KeepAlive<T> {
  timeout_nanos: i64,
  shared: Arc<LockCell<KeepAliveShared<T>>>,
  timers: StageTimers,
}

impl<T: Send + 'static> KeepAlive<T> {
  fn restart_deadline(&self) {
    let now = self.timers.now_nanos();
    let timeout = self.timeout_nanos;
    self.shared.with(|shared| shared.deadline = IdleDeadline::start(now, timeout));
  }

  // `emitInjectedElementOrReschedule`
  fn inject_or_reschedule(&self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let now = self.timers.now_nanos();
    match self.shared.with(|shared| KeepAliveDecision::decide(shared.deadline, now)) {
      | KeepAliveDecision::Reschedule { nanos } => self
        .timers
        .schedule_once(TimerKey::STAGE, Duration::from_nanos(nanos.unsigned_abs()))
        .map_err(StreamError::from_error),
      | KeepAliveDecision::Inject => {
        let Some(inject) = self.shared.with(|shared| shared.inject.take()) else {
          return Err(StreamError::from_message("keep-alive injection is already running"));
        };
        let element = inject();
        let previous = self.shared.with(|shared| shared.inject.replace(inject));
        drop(previous);
        cx.push(OUT, element).map_err(protocol_failure)?;
        self.restart_deadline();
        Ok(())
      },
    }
  }
}

impl<T: Send + 'static> InHandler for KeepAlive<T> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.restart_deadline();
    self.timers.cancel(TimerKey::STAGE);
    if cx.is_available_out(OUT) {
      let element = cx.grab_boxed::<T>(IN)?;
      cx.push_any(OUT, element).map_err(protocol_failure)?;
      cx.pull(IN).map_err(protocol_failure)?;
    }
    Ok(())
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if !cx.is_available_in(IN) {
      cx.complete_stage();
    }
    Ok(())
  }
}

impl<T: Send + 'static> OutHandler for KeepAlive<T> {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if cx.is_available_in(IN) {
      let element = cx.grab_boxed::<T>(IN)?;
      cx.push_any(OUT, element).map_err(protocol_failure)?;
      if cx.is_closed_in(IN) {
        cx.complete_stage();
      } else {
        cx.pull(IN).map_err(protocol_failure)?;
      }
      Ok(())
    } else {
      self.inject_or_reschedule(cx)
    }
  }
}

impl<T: Send + 'static> TimerHandler for KeepAlive<T> {
  fn on_timer(&mut self, cx: &mut StageContext<'_>, _key: TimerKey) -> Result<(), StreamError> {
    self.inject_or_reschedule(cx)
  }
}

/// Injects `inject()` downstream whenever no upstream element passed for `timeout` while
/// downstream waits (`keepAlive`).
pub struct KeepAliveStage<T> {
  timeout: Duration,
  inject: InjectFn<T>,
}

impl<T> Clone for KeepAliveStage<T> {
  fn clone(&self) -> Self {
    Self { timeout: self.timeout, inject: self.inject.clone() }
  }
}

impl<T: Send + 'static> KeepAliveStage<T> {
  /// Creates the reusable operator injecting `inject()` after `timeout` of silence.
  #[must_use]
  pub fn new(timeout: Duration, inject: impl Fn() -> T + Send + Sync + 'static) -> Self {
    let boxed: Box<dyn Fn() -> T + Send + Sync> = Box::new(inject);
    Self { timeout, inject: Arc::from(boxed) }
  }

  /// Builds the stage at `stage_id`, wired to `in_conn` and `out_conn`, with its timer in
  /// `registry`.
  #[must_use]
  pub fn build_stage_logic(
    &self,
    stage_id: usize,
    in_conn: usize,
    out_conn: usize,
    registry: &StageTimerRegistry,
  ) -> StageLogic {
    let timeout_nanos = SharedClock::nanos_of(self.timeout);
    let timers = registry.stage_timers(stage_id);
    let shared = Arc::new(LockCell::new(KeepAliveShared {
      deadline: IdleDeadline::start(timers.now_nanos(), timeout_nanos),
      inject: Some(self.inject.clone()),
    }));
    let handler = || KeepAlive { timeout_nanos, shared: shared.clone(), timers: timers.clone() };
    let mut logic = StageLogic::new(vec![in_conn], vec![out_conn]);
    logic.set_label("IdleInject");
    let start = handler();
    logic.set_pre_start(move |cx| {
      start.restart_deadline();
      cx.pull(IN).map_err(protocol_failure)
    });
    logic.set_in_handler(IN.index(), Box::new(handler()));
    logic.set_out_handler(OUT.index(), Box::new(handler()));
    registry.install(&mut logic, stage_id, Box::new(handler()));
    logic
  }
}
