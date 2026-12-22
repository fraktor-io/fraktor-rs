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

//! Initial timeout operator (`Timers.Initial`, `Timers.scala:54-82`).

use alloc::{boxed::Box, vec};
use core::time::Duration;

use super::{StreamTimeoutError, StreamTimeoutKind};
use crate::async_time::{protocol_failure, PullUpstream, StageTimerRegistry, TimerHandler, TimerKey};
use crate::kernel::{
  error::StreamError,
  shape::{InletId, OutletId},
  stage::{InHandler, StageContext, StageLogic},
  sync::{Arc, LockCell},
};

const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);

struct InitialIn {
  initial_has_passed: Arc<LockCell<bool>>,
}

impl InHandler for InitialIn {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.initial_has_passed.with(|passed| *passed = true);
    let element = cx.grab_any(IN).ok_or_else(|| StreamError::from_message("initial timeout: no element to grab"))?;
    cx.push_any(OUT, element).map_err(protocol_failure)
  }
}

struct InitialTimer {
  timeout: Duration,
  initial_has_passed: Arc<LockCell<bool>>,
}

impl TimerHandler for InitialTimer {
  fn on_timer(&mut self, cx: &mut StageContext<'_>, _key: TimerKey) -> Result<(), StreamError> {
    if !self.initial_has_passed.with(|passed| *passed) {
      cx.fail_stage(StreamError::from_error(StreamTimeoutError::new(StreamTimeoutKind::Initial, self.timeout)));
    }
    Ok(())
  }
}

/// Fails the stream when its first element does not pass within `timeout` (`initialTimeout`).
#[derive(Clone, Copy)]
pub struct InitialTimeoutStage {
  timeout: Duration,
}

impl InitialTimeoutStage {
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
    let passed = Arc::new(LockCell::new(false));
    let mut logic = StageLogic::new(vec![in_conn], vec![out_conn]);
    logic.set_label("InitialTimeout");
    let timers = registry.stage_timers(stage_id);
    let timeout = self.timeout;
    logic.set_pre_start(move |_cx| {
      timers.schedule_once(TimerKey::STAGE, timeout);
      Ok(())
    });
    logic.set_in_handler(IN.index(), Box::new(InitialIn { initial_has_passed: passed.clone() }));
    logic.set_out_handler(OUT.index(), Box::new(PullUpstream));
    registry.install(&mut logic, stage_id, Box::new(InitialTimer { timeout, initial_has_passed: passed }));
    logic
  }
}
