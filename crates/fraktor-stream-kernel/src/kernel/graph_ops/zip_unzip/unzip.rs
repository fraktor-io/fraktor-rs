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

//! `Unzip` fan-out junction (`Graph.scala:1202-1226`, `UnzipWithApply.scala.template:50-100`).

use alloc::{boxed::Box, vec::Vec};
use core::marker::PhantomData;

use super::FanOutShape2;
use crate::kernel::{
  error::StreamError,
  graph_ops::{
    port_signals::{cancel_stage, pull_inlet, push_element},
    GraphStage, Inlet, Outlet,
  },
  shape::{InletId, OutletId},
  stage::{CreateContext, InHandler, OutHandler, StageContext, StageLogic},
  sync::{Arc, LockCell},
  traversal::NotUsed,
};

const IN: InletId = InletId::new(0);
const OUT0: OutletId = OutletId::new(0);
const OUT1: OutletId = OutletId::new(1);

/// Splits each pair into its two outputs, pulling upstream only once every running output pulled;
/// cancels upstream once every output cancelled (`Unzip`).
pub struct Unzip<A, B> {
  _marker: PhantomData<fn() -> (A, B)>,
}

impl<A, B> Unzip<A, B> {
  /// Creates an unzip (`Unzip.apply`, `Graph.scala:1207`).
  #[must_use]
  pub const fn new() -> Self {
    Self { _marker: PhantomData }
  }
}

impl<A, B> Default for Unzip<A, B> {
  fn default() -> Self {
    Self::new()
  }
}

/// `pending_count` counts the running outputs that have not pulled since the last element;
/// `pending[i]` says output `i` still owes a pull.
struct UnzipState {
  pending_count: u8,
  downstream_running: u8,
  pending: [bool; 2],
}

struct UnzipInHandler<A, B> {
  state: Arc<LockCell<UnzipState>>,
  _marker: PhantomData<fn() -> (A, B)>,
}

impl<A: Send + 'static, B: Send + 'static> InHandler for UnzipInHandler<A, B> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let (left, right): (A, B) = cx.grab(IN)?;
    let open = [!cx.is_closed_out(OUT0), !cx.is_closed_out(OUT1)];
    if open[0] {
      push_element(cx, OUT0, left)?;
    }
    if open[1] {
      push_element(cx, OUT1, right)?;
    }
    self.state.with(|state| {
      for (pending, open) in state.pending.iter_mut().zip(open) {
        *pending |= open;
      }
      state.pending_count = state.downstream_running;
    });
    Ok(())
  }
}

struct UnzipOutHandler {
  index: usize,
  state: Arc<LockCell<UnzipState>>,
}

impl OutHandler for UnzipOutHandler {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let index = self.index;
    let all_pulled = self.state.with(|state| {
      state.pending_count -= 1;
      state.pending[index] = false;
      state.pending_count == 0
    });
    if all_pulled {
      pull_inlet(cx, IN)?;
    }
    Ok(())
  }

  fn on_downstream_finish(&mut self, cx: &mut StageContext<'_>, cause: Option<StreamError>) -> Result<(), StreamError> {
    let index = self.index;
    let (running, all_pulled) = self.state.with(|state| {
      state.downstream_running -= 1;
      if state.downstream_running > 0 && state.pending[index] {
        state.pending_count -= 1;
      }
      (state.downstream_running, state.pending_count == 0)
    });
    if running == 0 {
      cancel_stage(cx, cause);
    } else if all_pulled && !cx.has_been_pulled(IN) {
      pull_inlet(cx, IN)?;
    }
    Ok(())
  }
}

impl<A: Send + 'static, B: Send + 'static> GraphStage for Unzip<A, B> {
  type Shape = FanOutShape2<(A, B), A, B>;
  type Mat = NotUsed;

  fn inlet_count(&self) -> usize {
    1
  }

  fn outlet_count(&self) -> usize {
    2
  }

  fn shape(&self, stage: usize) -> Self::Shape {
    FanOutShape2::new(Inlet::new(stage, 0), Outlet::new(stage, 0), Outlet::new(stage, 1))
  }

  fn create_logic_and_materialized_value(
    &self,
    in_connections: Vec<usize>,
    out_connections: Vec<usize>,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let state = Arc::new(LockCell::new(UnzipState { pending_count: 2, downstream_running: 2, pending: [true; 2] }));
    let mut logic = StageLogic::new(in_connections, out_connections);
    logic.set_label("Unzip");
    logic.set_cancellation_strategy(cx.inherited().effective_cancellation_strategy());
    logic.set_in_handler(0, Box::new(UnzipInHandler::<A, B> { state: state.clone(), _marker: PhantomData }));
    for index in [OUT0.index(), OUT1.index()] {
      logic.set_out_handler(index, Box::new(UnzipOutHandler { index, state: state.clone() }));
    }
    Ok((logic, NotUsed))
  }
}
