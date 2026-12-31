// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! A fan-out stage whose observer stores at most the latest undemanded element.

use alloc::{boxed::Box, vec, vec::Vec};
use core::{marker::PhantomData, mem};

use fraktor_stream_domain::graph_ops::{PortName, WireTapBranch};

use crate::kernel::{
  error::StreamError,
  graph_ops::{
    port_signals::{pull_inlet, push_element},
    GraphStage,
  },
  shape::{Inlet, InletId, Outlet, OutletId, UniformFanOutShape},
  stage::{CreateContext, InHandler, OutHandler, StageContext, StageLogic},
  sync::{Arc, LockCell},
  traversal::NotUsed,
};

#[cfg(test)]
#[path = "wire_tap_test.rs"]
mod tests;

const INPUT: InletId = InletId::new(0);
const MAIN: OutletId = OutletId::new(0);
const TAP: OutletId = OutletId::new(1);

/// Sends every element to the main outlet and copies elements to a best-effort tap.
pub struct WireTap<T>(PhantomData<fn() -> T>);

impl<T> WireTap<T> {
  /// Creates the main outlet on port 0 and the tap outlet on port 1.
  #[must_use]
  pub const fn new() -> Self {
    Self(PhantomData)
  }
}

impl<T> Default for WireTap<T> {
  fn default() -> Self {
    Self::new()
  }
}

fn replace_pending<T>(pending: &LockCell<Option<T>>, value: Option<T>) {
  let previous = pending.with(|slot| mem::replace(slot, value));
  StreamError::run_cleanup(move || previous);
}

struct WireTapIn<T> {
  pending: Arc<LockCell<Option<T>>>,
}

impl<T: Clone + Send + 'static> InHandler for WireTapIn<T> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element = cx.grab::<T>(INPUT)?;
    let tap = (!cx.is_closed_out(TAP)).then(|| element.clone());
    push_element(cx, MAIN, element)?;
    let Some(copy) = tap else {
      return Ok(());
    };
    if cx.is_available_out(TAP) {
      return push_element(cx, TAP, copy);
    }
    replace_pending(&self.pending, Some(copy));
    Ok(())
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    replace_pending(&self.pending, None);
    cx.complete_stage();
    Ok(())
  }

  fn on_upstream_failure(&mut self, cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    replace_pending(&self.pending, None);
    cx.fail_stage(error);
    Ok(())
  }
}

struct WireTapOut<T> {
  branch: WireTapBranch,
  pending: Arc<LockCell<Option<T>>>,
}

impl<T: Send + 'static> OutHandler for WireTapOut<T> {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if self.branch.controls_upstream() {
      pull_inlet(cx, INPUT)
    } else if let Some(pending) = self.pending.with(Option::take) {
      push_element(cx, TAP, pending)
    } else {
      Ok(())
    }
  }

  fn on_downstream_finish(&mut self, cx: &mut StageContext<'_>, cause: Option<StreamError>) -> Result<(), StreamError> {
    replace_pending(&self.pending, None);
    if self.branch.controls_upstream() {
      cx.cancel_stage(cause);
    }
    Ok(())
  }
}

impl<T: Clone + Send + 'static> GraphStage for WireTap<T> {
  type Shape = UniformFanOutShape<T>;
  type Mat = NotUsed;

  fn inlet_count(&self) -> usize {
    1
  }

  fn outlet_count(&self) -> usize {
    2
  }

  fn outlet_name(&self, port: usize) -> PortName {
    PortName::new("WireTap", if port == 0 { "outMain" } else { "outTap" })
  }

  fn shape(&self, stage: usize) -> Self::Shape {
    UniformFanOutShape::new(Inlet::new(stage, 0), vec![Outlet::new(stage, 0), Outlet::new(stage, 1)])
  }

  fn create_logic_and_materialized_value(
    &self,
    inputs: Vec<usize>,
    outputs: Vec<usize>,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let pending = Arc::new(LockCell::new(None));
    let mut logic = StageLogic::new(inputs, outputs);
    logic.set_label("WireTap");
    logic.set_attributes(cx.inherited());
    logic.set_in_handler(0, Box::new(WireTapIn::<T> { pending: pending.clone() }));
    logic.set_out_handler(0, Box::new(WireTapOut { branch: WireTapBranch::Main, pending: pending.clone() }));
    logic.set_out_handler(1, Box::new(WireTapOut { branch: WireTapBranch::Tap, pending }));
    Ok((logic, NotUsed))
  }
}
