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

//! Completion timeout operator (`Timers.Completion`, `Timers.scala:88-104`).

use alloc::{boxed::Box, vec};
use core::time::Duration;

use super::{StreamTimeoutError, StreamTimeoutKind};
use crate::async_time::{protocol_failure, PullUpstream, StageTimerRegistry, TimerHandler, TimerKey};
use crate::kernel::{
  error::StreamError,
  shape::{InletId, OutletId},
  stage::{InHandler, StageContext, StageLogic},
};

const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);

struct PassThrough;

impl InHandler for PassThrough {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element = cx.grab_any(IN).ok_or_else(|| StreamError::from_message("completion timeout: no element to grab"))?;
    cx.push_any(OUT, element).map_err(protocol_failure)
  }
}

struct CompletionTimer {
  timeout: Duration,
}

impl TimerHandler for CompletionTimer {
  fn on_timer(&mut self, cx: &mut StageContext<'_>, _key: TimerKey) -> Result<(), StreamError> {
    cx.fail_stage(StreamError::from_error(StreamTimeoutError::new(StreamTimeoutKind::Completion, self.timeout)));
    Ok(())
  }
}

/// Fails the stream when it does not complete within `timeout` (`completionTimeout`).
#[derive(Clone, Copy)]
pub struct CompletionTimeoutStage {
  timeout: Duration,
}

impl CompletionTimeoutStage {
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
    let mut logic = StageLogic::new(vec![in_conn], vec![out_conn]);
    logic.set_label("CompletionTimeout");
    let timers = registry.stage_timers(stage_id);
    let timeout = self.timeout;
    logic.set_pre_start(move |_cx| {
      timers.schedule_once(TimerKey::STAGE, timeout);
      Ok(())
    });
    logic.set_in_handler(IN.index(), Box::new(PassThrough));
    logic.set_out_handler(OUT.index(), Box::new(PullUpstream));
    registry.install(&mut logic, stage_id, Box::new(CompletionTimer { timeout }));
    logic
  }
}
