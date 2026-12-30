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

//! `Balance` fan-out junction (`Graph.scala:985-1084`).

use alloc::{boxed::Box, collections::VecDeque, vec, vec::Vec};
use core::marker::PhantomData;

use fraktor_stream_domain::graph_ops::{BalanceDemand, PortName};

use super::JunctionConfigError;
use crate::kernel::{
  error::StreamError,
  graph_ops::{
    port_signals::{cancel_stage, pull_inlet, push_element},
    GraphStage,
  },
  shape::{Inlet, InletId, Outlet, OutletId, UniformFanOutShape},
  stage::{CreateContext, InHandler, OutHandler, StageContext, StageLogic},
  sync::{Arc, LockCell},
  traversal::NotUsed,
};

/// Sends each upstream element to the first output with demand (`Balance`).
pub struct Balance<T> {
  output_ports: usize,
  wait_for_all_downstreams: bool,
  eager_cancel: bool,
  _marker: PhantomData<fn() -> T>,
}

impl<T> Balance<T> {
  /// Creates a balance with `output_ports` outputs (`Balance.apply`, `Graph.scala:988`).
  ///
  /// # Errors
  /// Returns an error if the port count is zero or exceeds `u32::MAX`.
  pub fn new(output_ports: usize, wait_for_all_downstreams: bool) -> Result<Self, JunctionConfigError> {
    Self::with_eager_cancel(output_ports, wait_for_all_downstreams, false)
  }

  /// Creates a balance that cancels upstream as soon as any output cancels when `eager_cancel`.
  ///
  /// # Errors
  /// Returns an error if the port count is zero or exceeds `u32::MAX`.
  pub fn with_eager_cancel(
    output_ports: usize,
    wait_for_all_downstreams: bool,
    eager_cancel: bool,
  ) -> Result<Self, JunctionConfigError> {
    JunctionConfigError::port_count(output_ports)?;
    Ok(Self { output_ports, wait_for_all_downstreams, eager_cancel, _marker: PhantomData })
  }
}

struct BalanceState {
  demand: BalanceDemand,
  pending_queue: VecDeque<usize>,
  has_pulled: Vec<bool>,
}

struct BalanceInHandler<T> {
  state: Arc<LockCell<BalanceState>>,
  _marker: PhantomData<fn() -> T>,
}

impl<T: Send + 'static> InHandler for BalanceInHandler<T> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    loop {
      let (next, more_pending) = self.state.with(|state| {
        let next = state.pending_queue.pop_front();
        (next, !state.pending_queue.is_empty())
      });
      let Some(index) = next else {
        return Ok(());
      };
      if !cx.is_closed_out(OutletId::new(index)) {
        let element: T = cx.grab(InletId::new(0))?;
        push_element(cx, OutletId::new(index), element)?;
        if more_pending {
          pull_inlet(cx, InletId::new(0))?;
        }
        return Ok(());
      }
      if !more_pending {
        return Ok(());
      }
    }
  }
}

struct BalanceOutHandler<T> {
  index: usize,
  eager_cancel: bool,
  state: Arc<LockCell<BalanceState>>,
  _marker: PhantomData<fn() -> T>,
}

impl<T: Send + 'static> OutHandler for BalanceOutHandler<T> {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let index = self.index;
    let (may_dispatch, no_pending) = self.state.with(|state| {
      if !state.has_pulled[index] {
        state.has_pulled[index] = true;
        state.demand = state.demand.on_first_pull();
      }
      (state.demand.may_dispatch(), state.pending_queue.is_empty())
    });
    let inlet = InletId::new(0);
    if !may_dispatch {
      self.state.with(|state| state.pending_queue.push_back(index));
    } else if cx.is_available_in(inlet) {
      if no_pending {
        let element: T = cx.grab(inlet)?;
        push_element(cx, OutletId::new(index), element)?;
      }
    } else {
      if !cx.has_been_pulled(inlet) && !cx.is_closed_in(inlet) {
        pull_inlet(cx, inlet)?;
      }
      self.state.with(|state| state.pending_queue.push_back(index));
    }
    Ok(())
  }

  fn on_downstream_finish(&mut self, cx: &mut StageContext<'_>, cause: Option<StreamError>) -> Result<(), StreamError> {
    let (index, eager_cancel) = (self.index, self.eager_cancel);
    let outcome = self.state.with(|state| {
      let has_pulled = state.has_pulled[index];
      let before = state.demand;
      let next = before.on_downstream_finish(eager_cancel, has_pulled);
      if let Some(demand) = next {
        state.demand = demand;
      }
      next.map(|demand| !has_pulled && !before.may_dispatch() && demand.may_dispatch())
    });
    match outcome {
      | None => cancel_stage(cx, cause),
      | Some(released) => {
        let inlet = InletId::new(0);
        if released && !cx.has_been_pulled(inlet) && !cx.is_closed_in(inlet) {
          pull_inlet(cx, inlet)?;
        }
      },
    }
    Ok(())
  }
}

impl<T: Send + 'static> GraphStage for Balance<T> {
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
    PortName::numbered("Balance", "out", port)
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
    let state = Arc::new(LockCell::new(BalanceState {
      demand: BalanceDemand::new(ports, self.wait_for_all_downstreams),
      pending_queue: VecDeque::with_capacity(self.output_ports),
      has_pulled: vec![false; self.output_ports],
    }));
    let mut logic = StageLogic::new(in_connections, out_connections);
    logic.set_label("Balance");
    logic.set_attributes(cx.inherited());
    logic.set_in_handler(0, Box::new(BalanceInHandler::<T> { state: state.clone(), _marker: PhantomData }));
    for index in 0..self.output_ports {
      logic.set_out_handler(
        index,
        Box::new(BalanceOutHandler::<T> {
          index,
          eager_cancel: self.eager_cancel,
          state: state.clone(),
          _marker: PhantomData,
        }),
      );
    }
    Ok((logic, NotUsed))
  }
}
