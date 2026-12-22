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

//! `intersperse` operator (`Ops.scala:757-797`).

use alloc::{boxed::Box, vec};

use crate::kernel::{
  error::StreamError,
  operators::{FlowStage, PullUpstreamOutHandler},
  shape::{InletId, OutletId},
  stage::{CreateContext, InHandler, StageContext, StageLogic},
  traversal::NotUsed,
};

const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);

/// Emits `inject` between consecutive elements, `start` before the first element and `end` after
/// the last; an empty stream still emits `start` and `end`.
#[derive(Clone)]
pub struct IntersperseStage<T> {
  start: Option<T>,
  inject: T,
  end: Option<T>,
}

impl<T: Clone + Send + Sync + 'static> IntersperseStage<T> {
  /// Creates a reusable `intersperse` operator; `intersperse(inject)` passes `None` for `start`
  /// and `end`.
  #[must_use]
  pub const fn new(start: Option<T>, inject: T, end: Option<T>) -> Self {
    Self { start, inject, end }
  }
}

struct IntersperseInHandler<T> {
  stage: IntersperseStage<T>,
  started: bool,
}

impl<T: Clone + Send + Sync + 'static> InHandler for IntersperseInHandler<T> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let elem = cx.grab::<T>(IN)?;
    let separator = if self.started { Some(self.stage.inject.clone()) } else { self.stage.start.clone() };
    self.started = true;
    cx.emit_multiple(OUT, separator.into_iter().chain([elem])).map_err(StreamError::from_protocol)
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let start = if self.started { None } else { self.stage.start.clone() };
    cx.emit_multiple(OUT, start.into_iter().chain(self.stage.end.clone())).map_err(StreamError::from_protocol)?;
    cx.complete_stage();
    Ok(())
  }
}

impl<T: Clone + Send + Sync + 'static> FlowStage for IntersperseStage<T> {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    out_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let mut logic = StageLogic::new(vec![in_conn], vec![out_conn]);
    logic.set_label("intersperse");
    logic.set_cancellation_strategy(cx.inherited().effective_cancellation_strategy());
    logic.set_in_handler(0, Box::new(IntersperseInHandler { stage: self.clone(), started: false }));
    logic.set_out_handler(0, Box::new(PullUpstreamOutHandler));
    Ok((logic, NotUsed))
  }
}
