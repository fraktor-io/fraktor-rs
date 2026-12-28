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

//! Time window whose elements are dropped (`DropWithin`, `Ops.scala:2256-2283`).

use alloc::{boxed::Box, vec};
use core::{marker::PhantomData, time::Duration};

use fraktor_stream_domain::async_time::IdleDeadline;

use crate::async_time::{protocol_failure, SharedClock};
use crate::kernel::{
  error::StreamError,
  operators::{FlowStage, PullUpstreamOutHandler, TypedFlowStage},
  shape::{InletId, OutletId},
  stage::{CreateContext, InHandler, StageContext, StageLogic},
  traversal::NotUsed,
};

const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);

/// Drops the elements that arrive until the window has passed. The clock is not read again after that.
struct DropUntilPassed {
  clock: SharedClock,
  /// The end of the window, or `None` once an element arrived after it.
  window: Option<IdleDeadline>,
}

impl InHandler for DropUntilPassed {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    // `System.nanoTime() - startNanoTime <= timeoutInNano`: the end of the window belongs to it.
    if self.window.is_some_and(|window| !window.is_expired(self.clock.now_nanos())) {
      return cx.pull(IN).map_err(protocol_failure);
    }
    self.window = None;
    let element = cx.grab_any(IN).ok_or_else(|| StreamError::from_message("dropWithin: no element to grab"))?;
    cx.push_any(OUT, element).map_err(protocol_failure)
  }
}

/// Drops the elements that arrive within `timeout` of the creation of the stage (`dropWithin`).
pub(crate) struct DropWithinStage<T> {
  timeout: Duration,
  _element: PhantomData<fn() -> T>,
}

impl<T> DropWithinStage<T> {
  pub(crate) const fn new(timeout: Duration) -> Self {
    Self { timeout, _element: PhantomData }
  }
}

impl<T: Send + 'static> TypedFlowStage for DropWithinStage<T> {
  type In = T;
  type Out = T;
}

impl<T: Send + 'static> FlowStage for DropWithinStage<T> {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    out_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let Some(registry) = cx.env().timers() else {
      return Err(StreamError::from_message("dropWithin needs the clock of a running stream"));
    };
    let clock = registry.clock().clone();
    let window = Some(IdleDeadline::start(clock.now_nanos(), SharedClock::nanos_of(self.timeout)));
    let mut logic = StageLogic::new(vec![in_conn], vec![out_conn]);
    logic.set_label("DropWithin");
    logic.set_attributes(cx.inherited());
    logic.set_in_handler(IN.index(), Box::new(DropUntilPassed { clock, window }));
    logic.set_out_handler(OUT.index(), Box::new(PullUpstreamOutHandler));
    Ok((logic, NotUsed))
  }
}
