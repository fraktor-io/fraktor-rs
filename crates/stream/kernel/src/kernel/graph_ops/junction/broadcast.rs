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

//! `Broadcast` fan-out junction (`Graph.scala:603-750`).

use alloc::{boxed::Box, vec, vec::Vec};
use core::marker::PhantomData;

use fraktor_stream_domain::graph_ops::{BroadcastCancelPolicy, BroadcastDemand, PortName};

use super::JunctionConfigError;
use crate::kernel::{
  error::StreamError,
  graph_ops::{
    port_signals::{cancel_stage, pull_inlet, push_element, upstream_pulled},
    GraphStage,
  },
  shape::{Inlet, InletId, Outlet, OutletId, UniformFanOutShape},
  stage::{CreateContext, InHandler, OutHandler, StageContext, StageLogic},
  sync::{Arc, LockCell},
  traversal::NotUsed,
};

/// Emits every upstream element to all running outputs; pulls upstream once every running output
/// pulled (`Broadcast`).
pub struct Broadcast<T> {
  output_ports: usize,
  policy: BroadcastCancelPolicy,
  non_eager: Vec<bool>,
  _marker: PhantomData<fn() -> T>,
}

impl<T> Broadcast<T> {
  /// Creates a broadcast with `output_ports` outputs (`Broadcast.apply`, `Graph.scala:606`).
  ///
  /// # Errors
  /// Returns an error if the port count is zero or exceeds `u32::MAX`.
  pub fn new(output_ports: usize, eager_cancel: bool) -> Result<Self, JunctionConfigError> {
    Self::with_non_eager_cancel_outputs(output_ports, eager_cancel, &[])
  }

  /// A broadcast to two outputs, each of which cancels the stage (`Broadcast(2, eagerCancel = true)`).
  pub(crate) fn eager_pair() -> Self {
    const EAGER: BroadcastCancelPolicy = match BroadcastCancelPolicy::new(true, false) {
      | Some(policy) => policy,
      | None => panic!("a policy without non-eager outputs is valid"),
    };
    Self { output_ports: 2, policy: EAGER, non_eager: vec![false; 2], _marker: PhantomData }
  }

  /// Creates a broadcast whose outputs in `non_eager_cancel_outputs` never cancel the stage
  /// eagerly (`Graph.scala:609-646`).
  ///
  /// # Errors
  /// Returns an error for an invalid port count, an unknown output index, or exceptions without eager cancellation.
  pub fn with_non_eager_cancel_outputs(
    output_ports: usize,
    eager_cancel: bool,
    non_eager_cancel_outputs: &[usize],
  ) -> Result<Self, JunctionConfigError> {
    JunctionConfigError::port_count(output_ports)?;
    let policy = BroadcastCancelPolicy::new(eager_cancel, !non_eager_cancel_outputs.is_empty())
      .ok_or(JunctionConfigError::NonEagerOutputsRequireEagerCancel)?;
    if let Some(&index) = non_eager_cancel_outputs
      .iter()
      .find(|&&index| !BroadcastCancelPolicy::accepts_non_eager_index(index, output_ports))
    {
      return Err(JunctionConfigError::NonEagerOutputOutOfRange(index));
    }
    let mut non_eager = vec![false; output_ports];
    for &index in non_eager_cancel_outputs {
      non_eager[index] = true;
    }
    Ok(Self { output_ports, policy, non_eager, _marker: PhantomData })
  }
}

struct BroadcastState {
  demand: BroadcastDemand,
  pending: Vec<bool>,
}

struct BroadcastInHandler<T> {
  output_ports: usize,
  state: Arc<LockCell<BroadcastState>>,
  _marker: PhantomData<fn() -> T>,
}

impl<T: Clone + Send + 'static> InHandler for BroadcastInHandler<T> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element: T = cx.grab(InletId::new(0))?;
    let open: Vec<usize> = (0..self.output_ports).filter(|&index| !cx.is_closed_out(OutletId::new(index))).collect();
    self.state.with(|state| {
      state.demand = state.demand.on_push();
      for &index in &open {
        state.pending[index] = true;
      }
    });
    if let Some((&last, rest)) = open.split_last() {
      for &index in rest {
        push_element(cx, OutletId::new(index), element.clone())?;
      }
      push_element(cx, OutletId::new(last), element)?;
    }
    Ok(())
  }
}

struct BroadcastOutHandler {
  index: usize,
  eager: bool,
  state: Arc<LockCell<BroadcastState>>,
}

impl OutHandler for BroadcastOutHandler {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let index = self.index;
    let demand = self.state.with(|state| {
      state.pending[index] = false;
      state.demand = state.demand.on_pull();
      state.demand
    });
    if demand.should_pull_upstream(upstream_pulled(cx, InletId::new(0))) {
      pull_inlet(cx, InletId::new(0))?;
    }
    Ok(())
  }

  fn on_downstream_finish(&mut self, cx: &mut StageContext<'_>, cause: Option<StreamError>) -> Result<(), StreamError> {
    let (index, eager) = (self.index, self.eager);
    let outcome = self.state.with(|state| {
      let was_pending = state.pending[index];
      let next = state.demand.on_downstream_finish(eager, was_pending);
      if let Some(demand) = next {
        state.demand = demand;
        state.pending[index] = false;
      }
      next.map(|demand| (demand, was_pending))
    });
    match outcome {
      | None => cancel_stage(cx, cause),
      | Some((demand, was_pending)) => {
        if was_pending && demand.should_pull_upstream(upstream_pulled(cx, InletId::new(0))) {
          pull_inlet(cx, InletId::new(0))?;
        }
      },
    }
    Ok(())
  }
}

impl<T: Clone + Send + 'static> GraphStage for Broadcast<T> {
  type Shape = UniformFanOutShape<T>;
  type Mat = NotUsed;

  fn is_type_preserving_fan_out(&self) -> bool {
    true
  }

  fn inlet_count(&self) -> usize {
    1
  }

  fn outlet_count(&self) -> usize {
    self.output_ports
  }

  fn outlet_name(&self, port: usize) -> PortName {
    PortName::numbered("Broadcast", "out", port)
  }

  fn shape(&self, stage: usize) -> Self::Shape {
    UniformFanOutShape::new(Inlet::new(stage, 0), (0..self.output_ports).map(|port| Outlet::new(stage, port)).collect())
  }

  fn create_logic_and_materialized_value(
    &self,
    in_connections: Vec<usize>,
    out_connections: Vec<usize>,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let ports = JunctionConfigError::port_count(self.output_ports).unwrap_or(u32::MAX);
    let state = Arc::new(LockCell::new(BroadcastState {
      demand: BroadcastDemand::new(ports),
      pending: vec![true; self.output_ports],
    }));
    let mut logic = StageLogic::new(in_connections, out_connections);
    logic.set_label("Broadcast");
    logic.set_attributes(cx.inherited());
    logic.set_in_handler(
      0,
      Box::new(BroadcastInHandler::<T> { output_ports: self.output_ports, state: state.clone(), _marker: PhantomData }),
    );
    for index in 0..self.output_ports {
      let eager = self.policy.cancels_stage_eagerly(self.non_eager[index]);
      logic.set_out_handler(index, Box::new(BroadcastOutHandler { index, eager, state: state.clone() }));
    }
    Ok((logic, NotUsed))
  }
}
