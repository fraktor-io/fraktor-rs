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

//! `Interleave` fan-in junction (`Graph.scala:440-542`).

use alloc::{boxed::Box, vec::Vec};
use core::marker::PhantomData;

use fraktor_stream_domain::graph_ops::{InterleaveCursor, PortName};

use super::JunctionConfigError;
use crate::kernel::{
  error::StreamError,
  graph_ops::{
    port_signals::{push_element, try_pull_inlet},
    GraphStage,
  },
  shape::{Inlet, InletId, Outlet, OutletId, UniformFanInShape},
  stage::{CreateContext, InHandler, OutHandler, StageContext, StageLogic},
  sync::{Arc, LockCell},
  traversal::NotUsed,
};

/// Emits `segment_size` elements from one input before switching to the next open input
/// (`Interleave`).
///
/// Pekko's `Interleave()` puts a detacher in front of every input; add this stage with
/// [`GraphDsl::add_with_detached_inputs`](super::super::GraphDsl::add_with_detached_inputs) for that.
pub struct Interleave<T> {
  cursor: InterleaveCursor,
  eager_close: bool,
  _marker: PhantomData<fn() -> T>,
}

impl<T> Interleave<T> {
  /// Creates an interleave with `input_ports` inputs (`Interleave.apply`, `Graph.scala:449-454`).
  ///
  /// # Errors
  /// Returns an error if the input count or segment size is zero or exceeds `u32::MAX`.
  pub fn new(input_ports: usize, segment_size: usize, eager_close: bool) -> Result<Self, JunctionConfigError> {
    let ports = u32::try_from(input_ports).map_err(|_| JunctionConfigError::TooManyPorts(input_ports))?;
    let segment = u32::try_from(segment_size).map_err(|_| JunctionConfigError::SegmentSizeTooLarge(segment_size))?;
    let cursor = InterleaveCursor::new(ports, segment)?;
    Ok(Self { cursor, eager_close, _marker: PhantomData })
  }
}

fn current_inlet(cursor: InterleaveCursor) -> InletId {
  InletId::new(cursor.current as usize)
}

fn switch_to_next_input(cx: &mut StageContext<'_>, cursor: InterleaveCursor) -> InterleaveCursor {
  let mut candidate = cursor.successor(cursor.current);
  loop {
    if !cx.is_closed_in(InletId::new(candidate as usize)) {
      return cursor.switch_to(candidate);
    }
    if candidate == cursor.current {
      cx.complete_stage();
      return cursor.switch_to(0);
    }
    candidate = cursor.successor(candidate);
  }
}

struct InterleaveInHandler<T> {
  index: usize,
  eager_close: bool,
  cursor: Arc<LockCell<InterleaveCursor>>,
  _marker: PhantomData<fn() -> T>,
}

impl<T: Send + 'static> InHandler for InterleaveInHandler<T> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element: T = cx.grab(InletId::new(self.index))?;
    push_element(cx, OutletId::new(0), element)?;
    let (mut cursor, switch) = self.cursor.with(|cursor| cursor.on_push());
    if switch {
      cursor = switch_to_next_input(cx, cursor);
    }
    self.cursor.with(|current| *current = cursor);
    Ok(())
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if self.eager_close {
      cx.complete_stage();
      return Ok(());
    }
    let mut cursor = self.cursor.with(|cursor| cursor.on_upstream_finish());
    if cursor.upstreams_closed() {
      self.cursor.with(|current| *current = cursor);
      cx.complete_stage();
      return Ok(());
    }
    if cursor.current as usize == self.index {
      cursor = switch_to_next_input(cx, cursor);
      self.cursor.with(|current| *current = cursor);
      if cx.is_available_out(OutletId::new(0)) {
        try_pull_inlet(cx, current_inlet(cursor))?;
      }
    } else {
      self.cursor.with(|current| *current = cursor);
    }
    Ok(())
  }
}

struct InterleaveOutHandler {
  cursor: Arc<LockCell<InterleaveCursor>>,
}

impl OutHandler for InterleaveOutHandler {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let cursor = self.cursor.with(|cursor| *cursor);
    try_pull_inlet(cx, current_inlet(cursor))
  }
}

impl<T: Send + 'static> GraphStage for Interleave<T> {
  type Shape = UniformFanInShape<T>;
  type Mat = NotUsed;

  fn inlet_count(&self) -> usize {
    self.cursor.input_ports as usize
  }

  fn outlet_count(&self) -> usize {
    1
  }

  fn inlet_name(&self, port: usize) -> PortName {
    PortName::numbered("Interleave", "in", port)
  }

  fn shape(&self, stage: usize) -> Self::Shape {
    UniformFanInShape::new((0..self.inlet_count()).map(|port| Inlet::new(stage, port)).collect(), Outlet::new(stage, 0))
  }

  fn create_logic_and_materialized_value(
    &self,
    in_connections: Vec<usize>,
    out_connections: Vec<usize>,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let input_ports = self.inlet_count();
    let cursor = Arc::new(LockCell::new(self.cursor));
    let mut logic = StageLogic::new(in_connections, out_connections);
    logic.set_label("Interleave");
    logic.set_attributes(cx.inherited());
    for index in 0..input_ports {
      logic.set_in_handler(
        index,
        Box::new(InterleaveInHandler::<T> {
          index,
          eager_close: self.eager_close,
          cursor: cursor.clone(),
          _marker: PhantomData,
        }),
      );
    }
    logic.set_out_handler(0, Box::new(InterleaveOutHandler { cursor }));
    Ok((logic, NotUsed))
  }
}
