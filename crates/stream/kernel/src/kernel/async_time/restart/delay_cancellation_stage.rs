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

//! An identity stage that delays the cancellation of its upstream (`DelayCancellationStage`,
//! `RestartFlow.scala:346-384`).

use alloc::{boxed::Box, format, vec};
use core::{marker::PhantomData, time::Duration};

use super::BackoffLog;
use crate::kernel::{
  async_time::{protocol_failure, StageTimers, TimerHandler, TimerKey},
  error::StreamError,
  operators::{FlowStage, SharedCore, TypedFlowStage},
  shape::{InletId, OutletId},
  stage::{CreateContext, InHandler, OutHandler, StageContext, StageLogic},
  traversal::NotUsed,
};

const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);
const LABEL: &str = "delayCancellation";

/// Passes elements on. When downstream has cancelled, upstream is cancelled `delay` later, and the
/// elements that come until then are ignored.
pub(crate) struct DelayCancellationStage<T> {
  delay: Duration,
  _element: PhantomData<fn() -> T>,
}

impl<T> DelayCancellationStage<T> {
  pub(crate) const fn new(delay: Duration) -> Self {
    Self { delay, _element: PhantomData }
  }
}

struct Core {
  delay: Duration,
  timers: StageTimers,
  log: BackoffLog,
  /// The cause for which downstream has cancelled, once it has.
  cancelled: Option<Option<StreamError>>,
}

struct Handler<T> {
  core: SharedCore<Core>,
  _element: PhantomData<fn() -> T>,
}

impl<T: Send + 'static> InHandler for Handler<T> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if self.core.run(|core| Ok(core.cancelled.is_some()))? {
      return Ok(());
    }
    let element = cx.grab_boxed::<T>(IN)?;
    cx.push_any(OUT, element).map_err(protocol_failure)
  }
}

impl<T: Send + 'static> OutHandler for Handler<T> {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.pull(IN).map_err(protocol_failure)
  }

  fn on_downstream_finish(
    &mut self,
    _cx: &mut StageContext<'_>,
    cause: Option<StreamError>,
  ) -> Result<(), StreamError> {
    self.core.run(|core| {
      core.cancelled = Some(cause);
      core.timers.schedule_once(TimerKey::STAGE, core.delay).map_err(StreamError::from_error)
    })
  }
}

struct Delayed(SharedCore<Core>);

impl TimerHandler for Delayed {
  fn on_timer(&mut self, cx: &mut StageContext<'_>, _key: TimerKey) -> Result<(), StreamError> {
    self.0.run(|core| {
      core.log.debug(|| format!("Stage was canceled after delay of {:?}", core.delay));
      cx.cancel_stage(core.cancelled.take().flatten());
      Ok(())
    })
  }
}

impl<T: Send + 'static> TypedFlowStage for DelayCancellationStage<T> {
  type In = T;
  type Out = T;
}

impl<T: Send + 'static> FlowStage for DelayCancellationStage<T> {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    out_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let (Some(registry), Some(stage_id)) = (cx.env().timers(), cx.stage_id()) else {
      return Err(StreamError::from_message("a restarting flow needs the stage timers of a running stream"));
    };
    let core = SharedCore::new(
      Core {
        delay: self.delay,
        timers: registry.stage_timers(stage_id),
        log: BackoffLog::of("DelayCancellationStage", cx),
        cancelled: None,
      },
      LABEL,
    );
    let mut logic = StageLogic::new(vec![in_conn], vec![out_conn]);
    logic.set_label(LABEL);
    logic.set_attributes(cx.inherited());
    logic.set_in_handler(IN.index(), Box::new(Handler::<T> { core: core.clone(), _element: PhantomData }));
    logic.set_out_handler(OUT.index(), Box::new(Handler::<T> { core: core.clone(), _element: PhantomData }));
    registry.install(&mut logic, stage_id, Box::new(Delayed(core)));
    Ok((logic, NotUsed))
  }
}
