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

//! Backpressure timeout operator (`Timers.BackpressureTimeout`, `Timers.scala:135-163`).

use alloc::{boxed::Box, vec};
use core::time::Duration;

use fraktor_stream_domain::async_time::{BackpressureDeadline, TimeoutCheckInterval};

use super::{StreamTimeoutError, StreamTimeoutKind};
use crate::kernel::{
  async_time::{protocol_failure, SharedClock, StageTimerRegistry, StageTimers, TimerHandler, TimerKey},
  error::StreamError,
  shape::{InletId, OutletId},
  stage::{InHandler, OutHandler, StageContext, StageLogic},
  sync::{Arc, LockCell},
};

const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);

struct BackpressureIn {
  timeout_nanos: i64,
  deadline: Arc<LockCell<BackpressureDeadline>>,
  timers: StageTimers,
}

impl InHandler for BackpressureIn {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element =
      cx.grab_any(IN).ok_or_else(|| StreamError::from_message("backpressure timeout: no element to grab"))?;
    cx.push_any(OUT, element).map_err(protocol_failure)?;
    let now = self.timers.now_nanos();
    let timeout = self.timeout_nanos;
    self.deadline.with(|deadline| *deadline = deadline.on_push(now, timeout));
    Ok(())
  }
}

struct BackpressureOut {
  deadline: Arc<LockCell<BackpressureDeadline>>,
}

impl OutHandler for BackpressureOut {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.deadline.with(|deadline| *deadline = deadline.on_pull());
    cx.pull(IN).map_err(protocol_failure)
  }
}

struct BackpressureTimer {
  timeout: Duration,
  deadline: Arc<LockCell<BackpressureDeadline>>,
  timers: StageTimers,
}

impl TimerHandler for BackpressureTimer {
  fn on_timer(&mut self, cx: &mut StageContext<'_>, _key: TimerKey) -> Result<(), StreamError> {
    let now = self.timers.now_nanos();
    if self.deadline.with(|deadline| deadline.is_expired(now)) {
      cx.fail_stage(StreamError::no_stack_trace(StreamTimeoutError::new(
        StreamTimeoutKind::Backpressure,
        self.timeout,
      )));
    }
    Ok(())
  }
}

/// Fails the stream when downstream signals no demand for `timeout` after an element was
/// pushed or the stage started (`backpressureTimeout`).
#[derive(Clone, Copy)]
pub struct BackpressureTimeoutStage {
  timeout: Duration,
}

impl BackpressureTimeoutStage {
  /// Creates the operator with `timeout`.
  #[must_use]
  pub const fn new(timeout: Duration) -> Self {
    Self { timeout }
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
    let deadline = Arc::new(LockCell::new(BackpressureDeadline::start(timers.now_nanos(), timeout_nanos)));
    let mut logic = StageLogic::new(vec![in_conn], vec![out_conn]);
    logic.set_label("BackpressureTimeout");
    let start_timers = timers.clone();
    let start_deadline = deadline.clone();
    logic.set_pre_start(move |_cx| {
      let now = start_timers.now_nanos();
      start_deadline.with(|deadline| *deadline = BackpressureDeadline::start(now, timeout_nanos));
      let interval = Duration::from_nanos(TimeoutCheckInterval::of(timeout_nanos).unsigned_abs());
      start_timers.schedule_with_fixed_delay(TimerKey::STAGE, interval, interval).map_err(StreamError::from_error)
    });
    logic.set_in_handler(
      IN.index(),
      Box::new(BackpressureIn { timeout_nanos, deadline: deadline.clone(), timers: timers.clone() }),
    );
    logic.set_out_handler(OUT.index(), Box::new(BackpressureOut { deadline: deadline.clone() }));
    registry.install(&mut logic, stage_id, Box::new(BackpressureTimer { timeout: self.timeout, deadline, timers }));
    logic
  }
}
