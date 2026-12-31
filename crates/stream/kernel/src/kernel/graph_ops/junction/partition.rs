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

//! `Partition` fan-out junction (`Graph.scala:842-970`).

use alloc::{boxed::Box, vec::Vec};
use core::{any::type_name, mem};

use fraktor_actor_port::execution_host;
use fraktor_stream_domain::{
  graph_ops::{PartitionDownstreams, PartitionTarget},
  supervision::SupervisionDirective,
};

use super::{JunctionConfigError, PartitionOutOfBoundsError};
use fraktor_stream_domain::graph_ops::PortName;

use crate::kernel::{
  attributes::SupervisionStrategyAttribute,
  error::StreamError,
  graph_ops::{
    port_signals::{cancel_stage, pull_inlet, push_element},
    GraphStage,
  },
  shape::{Inlet, InletId, Outlet, OutletId, UniformFanOutShape},
  stage::{CreateContext, InHandler, OutHandler, StageContext, StageLogic},
  supervision::SupervisionDecider,
  sync::{Arc, LockCell},
  traversal::NotUsed,
};

type Partitioner<T> = Arc<dyn Fn(&T) -> Result<i64, StreamError> + Send + Sync>;

/// Routes each upstream element to the output chosen by a partitioner (`Partition`).
pub struct Partition<T> {
  output_ports: usize,
  partitioner: Partitioner<T>,
  eager_cancel: bool,
  decider: SupervisionDecider,
}

impl<T: Send + 'static> Partition<T> {
  /// Creates a partition with `output_ports` outputs (`Partition.apply`, `Graph.scala:849`).
  ///
  /// # Errors
  /// Returns an error if the port count is zero or exceeds `u32::MAX`.
  pub fn new(
    output_ports: usize,
    partitioner: impl Fn(&T) -> i64 + Send + Sync + 'static,
  ) -> Result<Self, JunctionConfigError> {
    Self::try_new(output_ports, move |element| Ok(partitioner(element)))
  }

  /// Creates a partition whose partitioner may fail; failures go through the supervision decider.
  ///
  /// # Errors
  /// Returns an error if the port count is zero or exceeds `u32::MAX`.
  pub fn try_new(
    output_ports: usize,
    partitioner: impl Fn(&T) -> Result<i64, StreamError> + Send + Sync + 'static,
  ) -> Result<Self, JunctionConfigError> {
    JunctionConfigError::port_count(output_ports)?;
    let partitioner: Partitioner<T> =
      Arc::from(Box::new(partitioner) as Box<dyn Fn(&T) -> Result<i64, StreamError> + Send + Sync>);
    Ok(Self { output_ports, partitioner, eager_cancel: false, decider: SupervisionDecider::stopping() })
  }

  /// Cancels upstream as soon as any output cancels.
  #[must_use]
  pub fn with_eager_cancel(mut self, eager_cancel: bool) -> Self {
    self.eager_cancel = eager_cancel;
    self
  }

  /// Sets the supervision decider applied to partitioner failures (`Graph.scala:861,883-889`).
  #[must_use]
  pub fn with_supervision_decider(mut self, decider: SupervisionDecider) -> Self {
    self.decider = decider;
    self
  }
}

struct PartitionState<T> {
  downstreams: PartitionDownstreams,
  pending: Option<(T, usize)>,
}

struct PartitionInHandler<T> {
  output_ports: usize,
  partitioner: Partitioner<T>,
  decider: SupervisionDecider,
  state: Arc<LockCell<PartitionState<T>>>,
}

impl<T: Send + 'static> PartitionInHandler<T> {
  fn pull_if_any_out_is_available(&self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if (0..self.output_ports).any(|index| cx.is_available_out(OutletId::new(index))) {
      pull_inlet(cx, InletId::new(0))?;
    }
    Ok(())
  }
}

impl<T: Send + 'static> InHandler for PartitionInHandler<T> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element: T = cx.grab(InletId::new(0))?;
    let ports = i64::try_from(self.output_ports).unwrap_or(i64::MAX);
    let partitioner = &self.partitioner;
    let mut outcome = None;
    let caught = execution_host().catch(&mut || outcome = Some(partitioner(&element)));
    let chosen = match (caught, outcome) {
      | (Ok(()), Some(chosen)) => chosen,
      | (Err(payload), _) => Err(StreamError::from_panic_payload(payload)),
      | (Ok(()), None) => Err(StreamError::from_message("partitioner returned no result")),
    };
    let routed = chosen.and_then(|index| match PartitionTarget::classify(index, ports) {
      | PartitionTarget::Route(target) => Ok(usize::try_from(target).unwrap_or(usize::MAX)),
      | PartitionTarget::OutOfBounds => {
        Err(StreamError::from_error(PartitionOutOfBoundsError::new(index, self.output_ports, type_name::<T>())))
      },
    });
    let index = match routed {
      | Ok(index) => index,
      | Err(error) => {
        StreamError::run_cleanup(move || element);
        match self.decider.decide(&error) {
          | SupervisionDirective::Stop => cx.fail_stage(error),
          | SupervisionDirective::Resume | SupervisionDirective::Restart => {
            StreamError::run_cleanup(move || error);
            pull_inlet(cx, InletId::new(0))?;
          },
        }
        return Ok(());
      },
    };
    let outlet = OutletId::new(index);
    if cx.is_closed_out(outlet) {
      StreamError::run_cleanup(move || element);
      return self.pull_if_any_out_is_available(cx);
    }
    if cx.is_available_out(outlet) {
      push_element(cx, outlet, element)?;
      return self.pull_if_any_out_is_available(cx);
    }
    let mut parked = Some((element, index));
    let replaced = self.state.with(|state| mem::replace(&mut state.pending, parked.take()));
    StreamError::run_cleanup(move || replaced);
    Ok(())
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if self.state.with(|state| state.pending.is_none()) {
      cx.complete_stage();
    }
    Ok(())
  }
}

struct PartitionOutHandler<T> {
  index: usize,
  eager_cancel: bool,
  state: Arc<LockCell<PartitionState<T>>>,
}

impl<T: Send + 'static> OutHandler for PartitionOutHandler<T> {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let index = self.index;
    let (taken, other_pending) = self.state.with(|state| match &state.pending {
      | Some((_, target)) if *target == index => (state.pending.take(), false),
      | Some(_) => (None, true),
      | None => (None, false),
    });
    let inlet = InletId::new(0);
    if let Some((element, _)) = taken {
      push_element(cx, OutletId::new(index), element)?;
      if cx.is_closed_in(inlet) {
        cx.complete_stage();
      } else if !cx.has_been_pulled(inlet) {
        pull_inlet(cx, inlet)?;
      }
    } else if !other_pending && !cx.has_been_pulled(inlet) && !cx.is_closed_in(inlet) {
      pull_inlet(cx, inlet)?;
    }
    Ok(())
  }

  fn on_downstream_finish(&mut self, cx: &mut StageContext<'_>, cause: Option<StreamError>) -> Result<(), StreamError> {
    let (index, eager_cancel) = (self.index, self.eager_cancel);
    let outcome = self.state.with(|state| {
      let next = state.downstreams.on_downstream_finish(eager_cancel);
      if let Some(downstreams) = next {
        state.downstreams = downstreams;
      }
      let dropped = match (&next, &state.pending) {
        | (Some(_), Some((_, target))) if *target == index => state.pending.take(),
        | _ => None,
      };
      (next.is_some(), dropped)
    });
    let (running, dropped) = outcome;
    if !running {
      StreamError::run_cleanup(move || dropped);
      cancel_stage(cx, cause);
      return Ok(());
    }
    if let Some(element) = dropped {
      StreamError::run_cleanup(move || element);
      let inlet = InletId::new(0);
      if cx.is_closed_in(inlet) {
        cancel_stage(cx, cause);
      } else if !cx.has_been_pulled(inlet) {
        pull_inlet(cx, inlet)?;
      }
    }
    Ok(())
  }
}

impl<T: Send + 'static> GraphStage for Partition<T> {
  type Shape = UniformFanOutShape<T>;
  type Mat = NotUsed;

  fn inlet_count(&self) -> usize {
    1
  }

  fn outlet_count(&self) -> usize {
    self.output_ports
  }

  fn outlet_name(&self, port: usize) -> PortName {
    PortName::numbered("Partition", "out", port)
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
    let state =
      Arc::new(LockCell::new(PartitionState::<T> { downstreams: PartitionDownstreams::new(ports), pending: None }));
    let decider = cx
      .inherited()
      .get::<SupervisionStrategyAttribute>()
      .map_or_else(|| self.decider.clone(), |attr| attr.decider().clone());
    let mut logic = StageLogic::new(in_connections, out_connections);
    logic.set_label("Partition");
    logic.set_attributes(cx.inherited());
    logic.set_in_handler(
      0,
      Box::new(PartitionInHandler {
        output_ports: self.output_ports,
        partitioner: self.partitioner.clone(),
        decider,
        state: state.clone(),
      }),
    );
    for index in 0..self.output_ports {
      logic.set_out_handler(
        index,
        Box::new(PartitionOutHandler { index, eager_cancel: self.eager_cancel, state: state.clone() }),
      );
    }
    Ok((logic, NotUsed))
  }
}
