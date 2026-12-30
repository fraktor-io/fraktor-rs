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

//! `MergePreferred` fan-in junction (`Graph.scala:189-314`).

use alloc::{boxed::Box, vec::Vec};
use core::marker::PhantomData;

use fraktor_stream_domain::graph_ops::{
  merge_preferred::{AfterPreferred, PreferredEmissions},
  FanInUpstreams, PortName,
};

use super::{JunctionConfigError, MergePreferredShape};
use crate::kernel::{
  error::StreamError,
  graph_ops::{port_signals::try_pull_inlet, GraphStage},
  shape::{Inlet, InletId, Outlet, OutletId},
  stage::{CreateContext, InHandler, OutHandler, StageContext, StageLogic},
  sync::{Arc, LockCell},
  traversal::NotUsed,
};

const OUT: OutletId = OutletId::new(0);

/// Emits elements of all inputs as they arrive, and those of the preferred input first when several
/// wait (`MergePreferred`).
///
/// At most two preferred elements wait for the demand of the receiver at a time. A secondary element
/// that arrives meanwhile stays at its input until the preferred input has none left.
///
/// As in Pekko, the stage emits only one of the secondary elements that still wait at their inputs
/// when it completes, and drops the others (`GraphStage.scala:1286-1333`).
pub struct MergePreferred<T> {
  secondary_ports: usize,
  eager_complete: bool,
  _marker: PhantomData<fn() -> T>,
}

impl<T> MergePreferred<T> {
  /// Creates a merge with a preferred input and `secondary_ports` other inputs (`MergePreferred.apply`,
  /// `Graph.scala:206-207`). With `eager_complete` it completes as soon as one input does.
  ///
  /// # Errors
  /// Returns an error if there is no secondary input or the inputs are more than `u32::MAX`.
  pub fn new(secondary_ports: usize, eager_complete: bool) -> Result<Self, JunctionConfigError> {
    JunctionConfigError::port_count(secondary_ports)?;
    JunctionConfigError::port_count(secondary_ports.saturating_add(1))?;
    Ok(Self { secondary_ports, eager_complete, _marker: PhantomData })
  }
}

/// The inputs of the stage, as the handlers and the callbacks of emitted elements see them.
struct Inputs<T> {
  /// The secondary inlets come before the preferred one.
  secondary_ports: usize,
  emissions: Arc<LockCell<PreferredEmissions>>,
  _marker: PhantomData<fn() -> T>,
}

impl<T> Clone for Inputs<T> {
  fn clone(&self) -> Self {
    Self { secondary_ports: self.secondary_ports, emissions: self.emissions.clone(), _marker: PhantomData }
  }
}

impl<T: Send + 'static> Inputs<T> {
  const fn preferred(&self) -> InletId {
    InletId::new(self.secondary_ports)
  }

  /// Emits the waiting preferred element unless too many of them are being emitted (`emitPreferred`).
  fn emit_preferred(&self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let started = self.emissions.with(|emissions| emissions.start().map(|started| *emissions = started).is_some());
    if !started {
      return Ok(());
    }
    let element: T = cx.grab(self.preferred())?;
    let inputs = self.clone();
    cx.emit_and_then(OUT, element, move |cx| inputs.on_emitted(cx))?;
    try_pull_inlet(cx, self.preferred())
  }

  /// Goes on after a preferred element was emitted (`emitted`).
  fn on_emitted(&self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let available = cx.is_available_in(self.preferred());
    let next = self.emissions.with(|emissions| {
      let (left, next) = emissions.on_emitted(available);
      *emissions = left;
      next
    });
    match next {
      | AfterPreferred::EmitPreferred => self.emit_preferred(cx),
      | AfterPreferred::EmitSecondary => self.emit_secondary(cx),
      | AfterPreferred::Wait => Ok(()),
    }
  }

  /// Emits every secondary element that waits at its input (`emitSecondary`).
  fn emit_secondary(&self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    for inlet in (0..self.secondary_ports).map(InletId::new) {
      if cx.is_available_in(inlet) {
        emit_from::<T>(cx, inlet)?;
      }
    }
    Ok(())
  }
}

/// Emits the element of a secondary `inlet` and then asks for the next one.
fn emit_from<T: Send + 'static>(cx: &mut StageContext<'_>, inlet: InletId) -> Result<(), StreamError> {
  let element: T = cx.grab(inlet)?;
  cx.emit_and_then(OUT, element, move |cx| try_pull_inlet(cx, inlet))
}

/// Counts the inputs that complete (`onComplete`, `Graph.scala:238-242`).
#[derive(Clone)]
struct OpenInputs(Arc<LockCell<FanInUpstreams>>);

impl OpenInputs {
  fn on_complete(&self, cx: &mut StageContext<'_>) {
    let open = self.0.with(|open| {
      *open = open.on_upstream_finish();
      *open
    });
    // The elements that are being emitted hold the completion back by themselves.
    if open.should_complete(false) {
      cx.complete_stage();
    }
  }
}

struct PreferredInHandler<T> {
  inputs: Inputs<T>,
  open: OpenInputs,
}

impl<T: Send + 'static> InHandler for PreferredInHandler<T> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.inputs.emit_preferred(cx)
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.open.on_complete(cx);
    Ok(())
  }
}

struct SecondaryInHandler<T> {
  inlet: InletId,
  inputs: Inputs<T>,
  open: OpenInputs,
}

impl<T: Send + 'static> InHandler for SecondaryInHandler<T> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if self.inputs.emissions.with(|emissions| emissions.blocks_secondary()) {
      return Ok(());
    }
    emit_from::<T>(cx, self.inlet)
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.open.on_complete(cx);
    Ok(())
  }
}

/// The inputs push without a demand, so a pull that finds no emission has nothing to do
/// (`eagerTerminateOutput`).
struct PreferredOutHandler;

impl OutHandler for PreferredOutHandler {
  fn on_pull(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }
}

impl<T: Send + 'static> GraphStage for MergePreferred<T> {
  type Shape = MergePreferredShape<T>;
  type Mat = NotUsed;

  fn inlet_count(&self) -> usize {
    self.secondary_ports + 1
  }

  fn outlet_count(&self) -> usize {
    1
  }

  /// Returns `preferred` for the inlet behind the secondary ones, `in0` and so on (`Graph.scala:191-198`).
  fn inlet_name(&self, port: usize) -> PortName {
    if port == self.secondary_ports {
      PortName::new("MergePreferred", "preferred")
    } else {
      PortName::numbered("MergePreferred", "in", port)
    }
  }

  fn shape(&self, stage: usize) -> Self::Shape {
    MergePreferredShape::new(
      (0..self.secondary_ports).map(|port| Inlet::new(stage, port)).collect(),
      Inlet::new(stage, self.secondary_ports),
      Outlet::new(stage, 0),
    )
  }

  fn create_logic_and_materialized_value(
    &self,
    in_connections: Vec<usize>,
    out_connections: Vec<usize>,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let input_ports = self.inlet_count();
    let ports = JunctionConfigError::port_count(input_ports).unwrap_or(u32::MAX);
    let open = OpenInputs(Arc::new(LockCell::new(FanInUpstreams::new(ports, self.eager_complete))));
    let inputs = Inputs::<T> {
      secondary_ports: self.secondary_ports,
      emissions: Arc::new(LockCell::new(PreferredEmissions::new())),
      _marker: PhantomData,
    };
    let mut logic = StageLogic::new(in_connections, out_connections);
    logic.set_label("MergePreferred");
    logic.set_attributes(cx.inherited());
    logic.set_pre_start(move |cx| {
      for index in 0..input_ports {
        try_pull_inlet(cx, InletId::new(index))?;
      }
      Ok(())
    });
    for index in 0..self.secondary_ports {
      let handler = SecondaryInHandler { inlet: InletId::new(index), inputs: inputs.clone(), open: open.clone() };
      logic.set_in_handler(index, Box::new(handler));
    }
    logic.set_in_handler(self.secondary_ports, Box::new(PreferredInHandler { inputs, open }));
    logic.set_out_handler(0, Box::new(PreferredOutHandler));
    Ok((logic, NotUsed))
  }
}
