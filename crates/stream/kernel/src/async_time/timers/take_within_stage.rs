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

//! Time window that completes the stream (`TakeWithin`, `Ops.scala:2235-2251`).

use alloc::{boxed::Box, vec};
use core::{marker::PhantomData, time::Duration};

use crate::async_time::{protocol_failure, TimerHandler, TimerKey};
use crate::kernel::{
  error::StreamError,
  operators::{FlowStage, PullUpstreamOutHandler, TypedFlowStage},
  shape::{InletId, OutletId},
  stage::{CreateContext, InHandler, StageContext, StageLogic},
  traversal::NotUsed,
};

const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);

struct PassThrough;

impl InHandler for PassThrough {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element = cx.grab_any(IN).ok_or_else(|| StreamError::from_message("takeWithin: no element to grab"))?;
    cx.push_any(OUT, element).map_err(protocol_failure)
  }
}

struct WindowEnd;

impl TimerHandler for WindowEnd {
  fn on_timer(&mut self, cx: &mut StageContext<'_>, _key: TimerKey) -> Result<(), StreamError> {
    cx.complete_stage();
    Ok(())
  }
}

/// Completes the stream `timeout` after the stage started (`takeWithin`).
pub(crate) struct TakeWithinStage<T> {
  timeout: Duration,
  _element: PhantomData<fn() -> T>,
}

impl<T> TakeWithinStage<T> {
  pub(crate) const fn new(timeout: Duration) -> Self {
    Self { timeout, _element: PhantomData }
  }
}

impl<T: Send + 'static> TypedFlowStage for TakeWithinStage<T> {
  type In = T;
  type Out = T;
}

impl<T: Send + 'static> FlowStage for TakeWithinStage<T> {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    out_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let (Some(registry), Some(stage_id)) = (cx.env().timers(), cx.stage_id()) else {
      return Err(StreamError::from_message("takeWithin needs the stage timers of a running stream"));
    };
    let mut logic = StageLogic::new(vec![in_conn], vec![out_conn]);
    logic.set_label("TakeWithin");
    logic.set_attributes(cx.inherited());
    let (timers, timeout) = (registry.stage_timers(stage_id), self.timeout);
    logic.set_pre_start(move |_cx| {
      timers.schedule_once(TimerKey::STAGE, timeout);
      Ok(())
    });
    logic.set_in_handler(IN.index(), Box::new(PassThrough));
    logic.set_out_handler(OUT.index(), Box::new(PullUpstreamOutHandler));
    registry.install(&mut logic, stage_id, Box::new(WindowEnd));
    Ok((logic, NotUsed))
  }
}
