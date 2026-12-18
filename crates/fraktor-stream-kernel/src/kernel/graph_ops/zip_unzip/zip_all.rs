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

//! `zipAll` fan-in junction (`Flow.scala:3224-3262`).

use alloc::{boxed::Box, vec::Vec};

use super::FanInShape2;
use crate::kernel::{
  error::StreamError,
  graph_ops::{
    port_signals::{pull_inlet, push_element, try_pull_inlet},
    GraphStage, Inlet, Outlet,
  },
  shape::{InletId, OutletId},
  stage::{CreateContext, InHandler, OutHandler, StageContext, StageLogic},
  sync::Arc,
  traversal::NotUsed,
};

const IN0: InletId = InletId::new(0);
const IN1: InletId = InletId::new(1);
const OUT: OutletId = OutletId::new(0);

/// Emits pairs like [`Zip`](super::Zip) while both inputs run, then pads the side that completed
/// with its default element; completes on the first downstream pull after both inputs completed
/// and nothing is left (`zipAll`).
pub struct ZipAll<A, B> {
  pads: Arc<(A, B)>,
}

impl<A, B> ZipAll<A, B> {
  /// Creates a zip-all padding a completed first input with `this_elem` and a completed second
  /// input with `that_elem` (`Flow.zipAll`, `Flow.scala:3235`).
  #[must_use]
  pub fn new(this_elem: A, that_elem: B) -> Self {
    Self { pads: Arc::new((this_elem, that_elem)) }
  }
}

fn drained(cx: &StageContext<'_>, inlet: InletId) -> bool {
  cx.is_closed_in(inlet) && !cx.is_available_in(inlet)
}

fn try_emit<A: Clone + Send + 'static, B: Clone + Send + 'static>(
  cx: &mut StageContext<'_>,
  pads: &(A, B),
) -> Result<(), StreamError> {
  if cx.is_available_out(OUT) {
    let left_ready = cx.is_available_in(IN0);
    let right_ready = cx.is_available_in(IN1);
    let pair = match (left_ready, right_ready) {
      | (true, true) => Some((cx.grab::<A>(IN0)?, cx.grab::<B>(IN1)?)),
      | (false, true) if drained(cx, IN0) => Some((pads.0.clone(), cx.grab::<B>(IN1)?)),
      | (true, false) if drained(cx, IN1) => Some((cx.grab::<A>(IN0)?, pads.1.clone())),
      | _ => None,
    };
    if let Some(pair) = pair {
      push_element(cx, OUT, pair)?;
      try_pull_inlet(cx, IN0)?;
      try_pull_inlet(cx, IN1)?;
    }
  }
  // Pekko completes `zipAll` only when the terminal `(passedEnd, passedEnd)` pair is pulled
  // (`Flow.scala:3239-3260`), so draining both inputs without a pending pull keeps the stage open.
  if cx.is_available_out(OUT) && drained(cx, IN0) && drained(cx, IN1) {
    cx.complete_stage();
  }
  Ok(())
}

struct ZipAllHandler<A, B> {
  pads: Arc<(A, B)>,
}

impl<A: Clone + Send + Sync + 'static, B: Clone + Send + Sync + 'static> InHandler for ZipAllHandler<A, B> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    try_emit(cx, &self.pads)
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    try_emit(cx, &self.pads)
  }
}

impl<A: Clone + Send + Sync + 'static, B: Clone + Send + Sync + 'static> OutHandler for ZipAllHandler<A, B> {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    try_emit(cx, &self.pads)
  }
}

impl<A: Clone + Send + Sync + 'static, B: Clone + Send + Sync + 'static> GraphStage for ZipAll<A, B> {
  type Shape = FanInShape2<A, B, (A, B)>;
  type Mat = NotUsed;

  fn inlet_count(&self) -> usize {
    2
  }

  fn outlet_count(&self) -> usize {
    1
  }

  fn shape(&self, stage: usize) -> Self::Shape {
    FanInShape2::new(Inlet::new(stage, 0), Inlet::new(stage, 1), Outlet::new(stage, 0))
  }

  fn create_logic_and_materialized_value(
    &self,
    in_connections: Vec<usize>,
    out_connections: Vec<usize>,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let mut logic = StageLogic::new(in_connections, out_connections);
    logic.set_label("ZipAll");
    logic.set_cancellation_strategy(cx.inherited().effective_cancellation_strategy());
    logic.set_pre_start(|cx| {
      pull_inlet(cx, IN0)?;
      pull_inlet(cx, IN1)
    });
    for inlet in [IN0, IN1] {
      logic.set_in_handler(inlet.index(), Box::new(ZipAllHandler { pads: self.pads.clone() }));
    }
    logic.set_out_handler(0, Box::new(ZipAllHandler { pads: self.pads.clone() }));
    Ok((logic, NotUsed))
  }
}
