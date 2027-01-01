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

//! `ZipWithN` fan-in junction (`Graph.scala:1266-1362`).

use alloc::{boxed::Box, vec::Vec};
use core::error::Error;

use fraktor_stream_domain::{
  graph_ops::{
    zip_with_n::{ZipDemand, ZipFollowUp},
    PortName,
  },
  supervision::SupervisionOutcome,
};

use crate::kernel::{
  attributes::Attributes,
  buffer::release,
  error::StreamError,
  graph_ops::{
    junction::JunctionConfigError,
    port_signals::{pull_inlet, push_element},
    GraphStage,
  },
  shape::{Inlet, InletId, Outlet, OutletId, UniformFanInShape},
  stage::{CreateContext, InHandler, OutHandler, StageContext, StageLogic},
  supervision::SupervisionDecider,
  sync::{Arc, LockCell},
  traversal::NotUsed,
};

const OUT: OutletId = OutletId::new(0);

pub(super) type ZipperFn<T, O> = dyn Fn(Vec<T>) -> Result<O, StreamError> + Send + Sync;

/// Emits what the zipper makes of one element of each input, in the order of the inputs, once every input
/// has an element and downstream pulled; completes when any input completes with no element waiting on it
/// (`ZipWithN`).
///
/// A failure of the zipper goes through the supervision decider. `Resume` and `Restart` drop the elements
/// and go on with the next ones (`Graph.scala:1314-1324`).
pub struct ZipWithN<T, O> {
  input_ports: u32,
  zipper: Arc<ZipperFn<T, O>>,
}

impl<T: Send + 'static, O: Send + 'static> ZipWithN<T, O> {
  /// Creates a zip with `input_ports` inputs, whose zipper fails by a panic (`ZipWithN.apply`,
  /// `Graph.scala:1271`).
  ///
  /// There may be no input at all, as in Pekko: then every pull calls the zipper with no element.
  ///
  /// # Errors
  /// Returns an error if the port count exceeds `u32::MAX`.
  pub fn new(
    input_ports: usize,
    zipper: impl Fn(Vec<T>) -> O + Send + Sync + 'static,
  ) -> Result<Self, JunctionConfigError> {
    Self::from_zipper(input_ports, Box::new(move |row| Ok(zipper(row))))
  }

  /// Creates a zip with `input_ports` inputs, whose zipper fails by an `Err` as well. It is supervised like
  /// a thrown exception.
  ///
  /// # Errors
  /// Returns an error if the port count exceeds `u32::MAX`.
  pub fn try_new<E: Error + Send + Sync + 'static>(
    input_ports: usize,
    zipper: impl Fn(Vec<T>) -> Result<O, E> + Send + Sync + 'static,
  ) -> Result<Self, JunctionConfigError> {
    Self::from_zipper(input_ports, Box::new(move |row| zipper(row).map_err(StreamError::from_error)))
  }

  fn from_zipper(input_ports: usize, zipper: Box<ZipperFn<T, O>>) -> Result<Self, JunctionConfigError> {
    Ok(Self::with_ports(JunctionConfigError::any_port_count(input_ports)?, zipper))
  }

  /// Creates a zip whose number of inputs is checked already.
  pub(super) fn with_ports(input_ports: u32, zipper: Box<ZipperFn<T, O>>) -> Self {
    Self { input_ports, zipper: Arc::from(zipper) }
  }
}

fn pull_all(cx: &mut StageContext<'_>, input_ports: usize) -> Result<(), StreamError> {
  (0..input_ports).try_for_each(|port| pull_inlet(cx, InletId::new(port)))
}

/// What the handlers of all ports share.
struct Zipping<T, O> {
  input_ports: usize,
  zipper: Arc<ZipperFn<T, O>>,
  decider: SupervisionDecider,
  /// False when the decider always stops: then a panic goes to the interpreter, which fails the stage.
  catches_panics: bool,
  demand: LockCell<ZipDemand>,
}

impl<T: Send + 'static, O: Send + 'static> Zipping<T, O> {
  /// Counts a signal and lets the row leave that it completes (`Graph.scala:1342-1343,1354-1355`).
  fn signalled(&self, cx: &mut StageContext<'_>, count: fn(ZipDemand) -> ZipDemand) -> Result<(), StreamError> {
    let is_row_due = self.demand.with(|demand| {
      *demand = count(*demand);
      demand.is_row_due()
    });
    if is_row_due {
      self.push_row(cx)?;
    }
    Ok(())
  }

  /// `pushAll` (`Graph.scala:1310-1329`).
  fn push_row(&self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let row = (0..self.input_ports).map(|port| cx.grab(InletId::new(port))).collect::<Result<Vec<T>, _>>()?;
    let zipped = if self.catches_panics {
      StreamError::catching(|| (self.zipper)(row)).unwrap_or_else(Err)
    } else {
      (self.zipper)(row)
    };
    match zipped {
      | Ok(element) => {
        push_element(cx, OUT, element)?;
        let follow_up = self.demand.with(|demand| demand.after_row());
        self.follow_up(cx, follow_up, None)
      },
      | Err(error) => {
        let (directive, error) = self.decider.judge(error)?;
        let outcome = SupervisionOutcome::resolve(directive);
        let follow_up = self.demand.with(|demand| {
          let (next, follow_up) = demand.after_failure(outcome);
          *demand = next;
          follow_up
        });
        if follow_up == ZipFollowUp::FailStage {
          return self.follow_up(cx, follow_up, Some(error));
        }
        release(error);
        self.follow_up(cx, follow_up, None)
      },
    }
  }

  fn follow_up(
    &self,
    cx: &mut StageContext<'_>,
    follow_up: ZipFollowUp,
    error: Option<StreamError>,
  ) -> Result<(), StreamError> {
    match (follow_up, error) {
      | (ZipFollowUp::PullAll, _) => return pull_all(cx, self.input_ports),
      | (ZipFollowUp::FailStage, Some(error)) => cx.fail_stage(error),
      | (ZipFollowUp::CompleteStage | ZipFollowUp::FailStage, _) => cx.complete_stage(),
    }
    Ok(())
  }
}

struct ZipWithNInHandler<T, O> {
  inlet: InletId,
  zipping: Arc<Zipping<T, O>>,
}

impl<T: Send + 'static, O: Send + 'static> InHandler for ZipWithNInHandler<T, O> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.zipping.signalled(cx, ZipDemand::on_push)
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let holds_element = cx.is_available_in(self.inlet);
    let goes_on = self.zipping.demand.with(|demand| {
      let next = demand.on_upstream_finish(holds_element);
      *demand = next.unwrap_or(*demand);
      next.is_some()
    });
    if !goes_on {
      cx.complete_stage();
    }
    Ok(())
  }
}

struct ZipWithNOutHandler<T, O> {
  zipping: Arc<Zipping<T, O>>,
}

impl<T: Send + 'static, O: Send + 'static> OutHandler for ZipWithNOutHandler<T, O> {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.zipping.signalled(cx, ZipDemand::on_pull)
  }
}

impl<T: Send + 'static, O: Send + 'static> GraphStage for ZipWithN<T, O> {
  type Shape = UniformFanInShape<T, O>;
  type Mat = NotUsed;

  fn initial_attributes(&self) -> Attributes {
    Attributes::name("zipWithN")
  }

  fn inlet_count(&self) -> usize {
    self.input_ports as usize
  }

  fn outlet_count(&self) -> usize {
    1
  }

  /// `UniformFanInShape(n)` names the ports (`UniformFanInShape.scala:32-34`).
  fn inlet_name(&self, port: usize) -> PortName {
    PortName::numbered("UniformFanIn", "in", port)
  }

  fn outlet_name(&self, _port: usize) -> PortName {
    PortName::new("UniformFanIn", "out")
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
    let decider = cx.inherited().supervision_decider();
    let catches_panics = !decider.is_stopping();
    let mut logic = StageLogic::new(in_connections, out_connections);
    logic.set_static_label("ZipWithN");
    logic.set_supervision_decider(decider.clone());
    logic.set_attributes(cx.inherited());
    logic.set_silent_stop_on_push(!catches_panics);
    logic.set_silent_stop_on_pull(!catches_panics);
    logic.set_pre_start(move |cx| pull_all(cx, input_ports));
    let zipping = Arc::new(Zipping {
      input_ports,
      zipper: self.zipper.clone(),
      decider,
      catches_panics,
      demand: LockCell::new(ZipDemand::new(self.input_ports)),
    });
    for port in 0..input_ports {
      logic.set_in_handler(port, Box::new(ZipWithNInHandler { inlet: InletId::new(port), zipping: zipping.clone() }));
    }
    logic.set_out_handler(0, Box::new(ZipWithNOutHandler { zipping }));
    Ok((logic, NotUsed))
  }
}
