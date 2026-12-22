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

//! `Zip` fan-in junction (`Graph.scala:1086-1110`, `ZipWithApply.scala.template:38-110`).

use alloc::{boxed::Box, vec::Vec};
use core::marker::PhantomData;

use super::FanInShape2;
use crate::kernel::{
  error::StreamError,
  graph_ops::{
    port_signals::{pull_inlet, push_element},
    GraphStage,
  },
  shape::{Inlet, InletId, Outlet, OutletId},
  stage::{CreateContext, InHandler, OutHandler, StageContext, StageLogic},
  sync::{Arc, LockCell},
  traversal::NotUsed,
};

const IN0: InletId = InletId::new(0);
const IN1: InletId = InletId::new(1);
const OUT: OutletId = OutletId::new(0);

/// Emits a pair once both inputs have an element and downstream pulled; completes when any input
/// completes with no element waiting on it (`Zip`).
pub struct Zip<A, B> {
  _marker: PhantomData<fn() -> (A, B)>,
}

impl<A, B> Zip<A, B> {
  /// Creates a zip (`Zip.apply`, `Graph.scala:1091`).
  #[must_use]
  pub const fn new() -> Self {
    Self { _marker: PhantomData }
  }
}

impl<A, B> Default for Zip<A, B> {
  fn default() -> Self {
    Self::new()
  }
}

/// `pending` counts the signals still missing before a pair can go out: a pull adds two, each
/// push takes one, so the pair is pushed exactly when it reaches zero.
struct ZipState {
  pending: i32,
  will_shut_down: bool,
}

fn push_pair<A: Send + 'static, B: Send + 'static>(
  cx: &mut StageContext<'_>,
  state: &Arc<LockCell<ZipState>>,
) -> Result<(), StreamError> {
  let left: A = cx.grab(IN0)?;
  let right: B = cx.grab(IN1)?;
  push_element(cx, OUT, (left, right))?;
  if state.with(|state| state.will_shut_down) {
    cx.complete_stage();
    return Ok(());
  }
  pull_inlet(cx, IN0)?;
  pull_inlet(cx, IN1)
}

struct ZipInHandler<A, B> {
  inlet: InletId,
  state: Arc<LockCell<ZipState>>,
  _marker: PhantomData<fn() -> (A, B)>,
}

impl<A: Send + 'static, B: Send + 'static> InHandler for ZipInHandler<A, B> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let ready = self.state.with(|state| {
      state.pending -= 1;
      state.pending == 0
    });
    if ready {
      push_pair::<A, B>(cx, &self.state)?;
    }
    Ok(())
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if !cx.is_available_in(self.inlet) {
      cx.complete_stage();
    }
    self.state.with(|state| state.will_shut_down = true);
    Ok(())
  }
}

struct ZipOutHandler<A, B> {
  state: Arc<LockCell<ZipState>>,
  _marker: PhantomData<fn() -> (A, B)>,
}

impl<A: Send + 'static, B: Send + 'static> OutHandler for ZipOutHandler<A, B> {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let ready = self.state.with(|state| {
      state.pending += 2;
      state.pending == 0
    });
    if ready {
      push_pair::<A, B>(cx, &self.state)?;
    }
    Ok(())
  }
}

impl<A: Send + 'static, B: Send + 'static> GraphStage for Zip<A, B> {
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
    let state = Arc::new(LockCell::new(ZipState { pending: 0, will_shut_down: false }));
    let mut logic = StageLogic::new(in_connections, out_connections);
    logic.set_label("Zip");
    logic.set_cancellation_strategy(cx.inherited().effective_cancellation_strategy());
    logic.set_pre_start(|cx| {
      pull_inlet(cx, IN0)?;
      pull_inlet(cx, IN1)
    });
    for inlet in [IN0, IN1] {
      logic.set_in_handler(
        inlet.index(),
        Box::new(ZipInHandler::<A, B> { inlet, state: state.clone(), _marker: PhantomData }),
      );
    }
    logic.set_out_handler(0, Box::new(ZipOutHandler::<A, B> { state, _marker: PhantomData }));
    Ok((logic, NotUsed))
  }
}
