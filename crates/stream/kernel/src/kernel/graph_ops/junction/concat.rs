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

//! `Concat` fan-in junction (`Graph.scala:1364-1452`).

use alloc::{boxed::Box, vec::Vec};
use core::marker::PhantomData;

use fraktor_stream_domain::graph_ops::{ConcatCursor, PortName};

use super::JunctionConfigError;
use crate::kernel::{
  error::StreamError,
  graph_ops::{
    port_signals::{pull_inlet, push_element},
    GraphStage,
  },
  shape::{Inlet, InletId, Outlet, OutletId, UniformFanInShape},
  stage::{CreateContext, InHandler, OutHandler, StageContext, StageLogic},
  sync::{Arc, LockCell},
  traversal::NotUsed,
};

/// Emits all elements of the first input, then of the second, and so on (`Concat`).
///
/// Pekko's `Concat()` puts a detacher in front of every input; add this stage with
/// [`GraphDsl::add_with_detached_inputs`](super::super::GraphDsl::add_with_detached_inputs) for that.
pub struct Concat<T> {
  input_ports: usize,
  _marker: PhantomData<fn() -> T>,
}

impl<T> Concat<T> {
  /// Creates a concat with `input_ports` inputs (`Concat(inputPorts, detachedInputs = false)`).
  ///
  /// # Errors
  /// Returns an error if the port count is zero or exceeds `u32::MAX`.
  pub fn new(input_ports: usize) -> Result<Self, JunctionConfigError> {
    JunctionConfigError::port_count(input_ports)?;
    Ok(Self { input_ports, _marker: PhantomData })
  }

  /// A concat of two inputs.
  pub(crate) const fn pair() -> Self {
    Self::before(1)
  }

  /// A concat of one input and `later` inputs after it (`those.length + 1`, `Flow.scala:3775`).
  pub(crate) const fn before(later: usize) -> Self {
    Self { input_ports: later + 1, _marker: PhantomData }
  }
}

fn index_u32(index: usize) -> u32 {
  u32::try_from(index).unwrap_or(u32::MAX)
}

struct ConcatInHandler<T> {
  index: usize,
  cursor: Arc<LockCell<ConcatCursor>>,
  _marker: PhantomData<fn() -> T>,
}

impl<T: Send + 'static> InHandler for ConcatInHandler<T> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element: T = cx.grab(InletId::new(self.index))?;
    push_element(cx, OutletId::new(0), element)
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let index = index_u32(self.index);
    let mut cursor = self.cursor.with(|cursor| *cursor);
    if !cursor.is_active(index) {
      return Ok(());
    }
    cursor = cursor.on_upstream_finish(index);
    while !cursor.is_exhausted() && cx.is_closed_in(InletId::new(cursor.active as usize)) {
      cursor = cursor.advance();
    }
    self.cursor.with(|current| *current = cursor);
    if cursor.is_exhausted() {
      cx.complete_stage();
    } else if cx.is_available_out(OutletId::new(0)) {
      pull_inlet(cx, InletId::new(cursor.active as usize))?;
    }
    Ok(())
  }
}

struct ConcatOutHandler {
  cursor: Arc<LockCell<ConcatCursor>>,
}

impl OutHandler for ConcatOutHandler {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let active = self.cursor.with(|cursor| cursor.active);
    pull_inlet(cx, InletId::new(active as usize))
  }
}

impl<T: Send + 'static> GraphStage for Concat<T> {
  type Shape = UniformFanInShape<T>;
  type Mat = NotUsed;

  fn inlet_count(&self) -> usize {
    self.input_ports
  }

  fn outlet_count(&self) -> usize {
    1
  }

  fn inlet_name(&self, port: usize) -> PortName {
    PortName::numbered("Concat", "in", port)
  }

  fn shape(&self, stage: usize) -> Self::Shape {
    UniformFanInShape::new((0..self.input_ports).map(|port| Inlet::new(stage, port)).collect(), Outlet::new(stage, 0))
  }

  fn create_logic_and_materialized_value(
    &self,
    in_connections: Vec<usize>,
    out_connections: Vec<usize>,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let cursor = Arc::new(LockCell::new(ConcatCursor::new(index_u32(self.input_ports))));
    let mut logic = StageLogic::new(in_connections, out_connections);
    logic.set_label("Concat");
    logic.set_attributes(cx.inherited());
    for index in 0..self.input_ports {
      logic
        .set_in_handler(index, Box::new(ConcatInHandler::<T> { index, cursor: cursor.clone(), _marker: PhantomData }));
    }
    logic.set_out_handler(0, Box::new(ConcatOutHandler { cursor }));
    Ok((logic, NotUsed))
  }
}
