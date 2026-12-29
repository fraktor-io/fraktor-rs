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

//! `Merge` fan-in junction (`Graph.scala:76-189`).

use alloc::{boxed::Box, collections::VecDeque, vec::Vec};
use core::marker::PhantomData;

use fraktor_stream_domain::graph_ops::{FanInUpstreams, PortName};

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

/// Emits elements of all inputs as they arrive, in arrival order when several wait (`Merge`).
pub struct Merge<T> {
  input_ports: usize,
  eager_complete: bool,
  _marker: PhantomData<fn() -> T>,
}

impl<T> Merge<T> {
  /// Creates a merge with `input_ports` inputs (`Merge.apply`, `Graph.scala:84`).
  ///
  /// # Errors
  /// Returns an error if the port count is zero or exceeds `u32::MAX`.
  pub fn new(input_ports: usize, eager_complete: bool) -> Result<Self, JunctionConfigError> {
    JunctionConfigError::port_count(input_ports)?;
    Ok(Self { input_ports, eager_complete, _marker: PhantomData })
  }
}

struct MergeState {
  upstreams: FanInUpstreams,
  pending_queue: VecDeque<usize>,
}

struct MergeInHandler<T> {
  index: usize,
  input_ports: usize,
  state: Arc<LockCell<MergeState>>,
  _marker: PhantomData<fn() -> T>,
}

impl<T: Send + 'static> InHandler for MergeInHandler<T> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let inlet = InletId::new(self.index);
    if cx.is_available_out(OutletId::new(0)) {
      let element: T = cx.grab(inlet)?;
      push_element(cx, OutletId::new(0), element)?;
      try_pull_inlet(cx, inlet)?;
    } else {
      let index = self.index;
      self.state.with(|state| state.pending_queue.push_back(index));
    }
    Ok(())
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let upstreams = self.state.with(|state| {
      state.upstreams = state.upstreams.on_upstream_finish();
      state.upstreams
    });
    if upstreams.eager_complete {
      for index in 0..self.input_ports {
        let inlet = InletId::new(index);
        if !cx.is_closed_in(inlet) {
          cx.cancel(inlet, None);
        }
      }
    }
    let has_pending = self.state.with(|state| !state.pending_queue.is_empty());
    if upstreams.should_complete(has_pending) {
      cx.complete_stage();
    }
    Ok(())
  }
}

struct MergeOutHandler<T> {
  state: Arc<LockCell<MergeState>>,
  _marker: PhantomData<fn() -> T>,
}

impl<T: Send + 'static> OutHandler for MergeOutHandler<T> {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    loop {
      let (next, upstreams, more_pending) = self.state.with(|state| {
        let next = state.pending_queue.pop_front();
        (next, state.upstreams, !state.pending_queue.is_empty())
      });
      let Some(index) = next else {
        if upstreams.upstreams_closed() {
          cx.complete_stage();
        }
        return Ok(());
      };
      let inlet = InletId::new(index);
      if cx.is_available_in(inlet) {
        let element: T = cx.grab(inlet)?;
        push_element(cx, OutletId::new(0), element)?;
        if upstreams.should_complete(more_pending) {
          cx.complete_stage();
        } else {
          try_pull_inlet(cx, inlet)?;
        }
        return Ok(());
      }
    }
  }
}

impl<T: Send + 'static> GraphStage for Merge<T> {
  type Shape = UniformFanInShape<T>;
  type Mat = NotUsed;

  fn inlet_count(&self) -> usize {
    self.input_ports
  }

  fn outlet_count(&self) -> usize {
    1
  }

  fn inlet_name(&self, port: usize) -> PortName {
    PortName::numbered("Merge", "in", port)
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
    let ports = JunctionConfigError::port_count(self.input_ports).unwrap_or(u32::MAX);
    let state = Arc::new(LockCell::new(MergeState {
      upstreams: FanInUpstreams::new(ports, self.eager_complete),
      pending_queue: VecDeque::with_capacity(self.input_ports),
    }));
    let input_ports = self.input_ports;
    let mut logic = StageLogic::new(in_connections, out_connections);
    logic.set_label("Merge");
    logic.set_attributes(cx.inherited());
    logic.set_pre_start(move |cx| {
      for index in 0..input_ports {
        try_pull_inlet(cx, InletId::new(index))?;
      }
      Ok(())
    });
    for index in 0..input_ports {
      logic.set_in_handler(
        index,
        Box::new(MergeInHandler::<T> { index, input_ports, state: state.clone(), _marker: PhantomData }),
      );
    }
    logic.set_out_handler(0, Box::new(MergeOutHandler::<T> { state, _marker: PhantomData }));
    Ok((logic, NotUsed))
  }
}
