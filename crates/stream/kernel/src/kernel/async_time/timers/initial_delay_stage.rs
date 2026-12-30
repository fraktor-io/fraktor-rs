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

//! Initial delay operator (`Timers.DelayInitial`, `Timers.scala:211-236`).

use alloc::{boxed::Box, vec};
use core::time::Duration;

use crate::kernel::{
  async_time::{protocol_failure, StageTimerRegistry, TimerHandler, TimerKey},
  error::StreamError,
  shape::{InletId, OutletId},
  stage::{InHandler, OutHandler, StageContext, StageLogic},
  sync::{Arc, LockCell},
};

const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);

struct DelayIn;

impl InHandler for DelayIn {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element = cx.grab_any(IN).ok_or_else(|| StreamError::from_message("initial delay: no element to grab"))?;
    cx.push_any(OUT, element).map_err(protocol_failure)
  }
}

struct DelayGate {
  open: Arc<LockCell<bool>>,
}

impl OutHandler for DelayGate {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if self.open.with(|open| *open) {
      cx.pull(IN).map_err(protocol_failure)?;
    }
    Ok(())
  }
}

impl TimerHandler for DelayGate {
  fn on_timer(&mut self, cx: &mut StageContext<'_>, _key: TimerKey) -> Result<(), StreamError> {
    self.open.with(|open| *open = true);
    if cx.is_available_out(OUT) {
      cx.pull(IN).map_err(protocol_failure)?;
    }
    Ok(())
  }
}

/// Holds back demand until `delay` has passed since the stage started (`initialDelay`).
#[derive(Clone, Copy)]
pub struct InitialDelayStage {
  delay: Duration,
}

impl InitialDelayStage {
  /// Creates the operator with `delay`.
  #[must_use]
  pub const fn new(delay: Duration) -> Self {
    Self { delay }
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
    let open = Arc::new(LockCell::new(false));
    let mut logic = StageLogic::new(vec![in_conn], vec![out_conn]);
    logic.set_label("DelayTimer");
    let timers = registry.stage_timers(stage_id);
    let delay = self.delay;
    let start_open = open.clone();
    logic.set_pre_start(move |_cx| {
      if delay.is_zero() {
        start_open.with(|open| *open = true);
      } else {
        timers.schedule_once(TimerKey::STAGE, delay).map_err(StreamError::from_error)?;
      }
      Ok(())
    });
    logic.set_in_handler(IN.index(), Box::new(DelayIn));
    logic.set_out_handler(OUT.index(), Box::new(DelayGate { open: open.clone() }));
    registry.install(&mut logic, stage_id, Box::new(DelayGate { open }));
    logic
  }
}
