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

//! Fall back to a second input only when the first completes without an element.

use alloc::{boxed::Box, vec, vec::Vec};
use core::marker::PhantomData;

use fraktor_stream_domain::graph_ops::{OrElseInput, PortName};

use crate::kernel::{
  error::StreamError,
  graph_ops::{
    port_signals::{push_element, try_pull_inlet},
    GraphStage,
  },
  shape::{Inlet, InletId, Outlet, OutletId, UniformFanInShape},
  stage::{CreateContext, InHandler, OutHandler, StageContext, StageLogic},
  traversal::NotUsed,
};

const PRIMARY: InletId = InletId::new(0);
const FALLBACK: InletId = InletId::new(1);
const OUTPUT: OutletId = OutletId::new(0);

/// Emits the primary input or, if it completes empty, the fallback input.
pub struct OrElse<T>(PhantomData<fn() -> T>);

impl<T> OrElse<T> {
  /// Creates an OrElse junction with the primary input on port 0.
  #[must_use]
  pub const fn new() -> Self {
    Self(PhantomData)
  }
}

impl<T> Default for OrElse<T> {
  fn default() -> Self {
    Self::new()
  }
}

fn selected_input(cx: &StageContext<'_>) -> Option<OrElseInput> {
  OrElseInput::select(!cx.is_closed_in(PRIMARY), fallback_open(cx))
}

fn fallback_open(cx: &StageContext<'_>) -> bool {
  !cx.is_closed_in(FALLBACK) && !cx.is_inlet_cancel_deferred(FALLBACK)
}

struct OrElseIn<T> {
  input: OrElseInput,
  element: PhantomData<fn() -> T>,
}

impl<T: Send + 'static> InHandler for OrElseIn<T> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let inlet = match self.input {
      | OrElseInput::Primary => PRIMARY,
      | OrElseInput::Fallback => FALLBACK,
    };
    if self.input.closes_fallback(fallback_open(cx)) {
      cx.cancel(FALLBACK, None);
    }
    let next = cx.grab::<T>(inlet)?;
    push_element(cx, OUTPUT, next)
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    match selected_input(cx) {
      | Some(OrElseInput::Fallback) if cx.is_available_out(OUTPUT) => try_pull_inlet(cx, FALLBACK),
      | Some(_) => Ok(()),
      | None => {
        cx.complete_stage();
        Ok(())
      },
    }
  }
}

struct OrElseOut;

impl OutHandler for OrElseOut {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    match selected_input(cx) {
      | Some(OrElseInput::Primary) => try_pull_inlet(cx, PRIMARY),
      | Some(OrElseInput::Fallback) => try_pull_inlet(cx, FALLBACK),
      | None => Ok(()),
    }
  }
}

impl<T: Send + 'static> GraphStage for OrElse<T> {
  type Shape = UniformFanInShape<T>;
  type Mat = NotUsed;

  fn inlet_count(&self) -> usize {
    2
  }

  fn outlet_count(&self) -> usize {
    1
  }

  fn inlet_name(&self, port: usize) -> PortName {
    PortName::new("OrElse", if port == 0 { "primary" } else { "secondary" })
  }

  fn shape(&self, stage: usize) -> Self::Shape {
    UniformFanInShape::new(vec![Inlet::new(stage, 0), Inlet::new(stage, 1)], Outlet::new(stage, 0))
  }

  fn create_logic_and_materialized_value(
    &self,
    inputs: Vec<usize>,
    outputs: Vec<usize>,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let mut logic = StageLogic::new(inputs, outputs);
    logic.set_label("OrElse");
    logic.set_attributes(cx.inherited());
    logic.set_in_handler(0, Box::new(OrElseIn::<T> { input: OrElseInput::Primary, element: PhantomData }));
    logic.set_in_handler(1, Box::new(OrElseIn::<T> { input: OrElseInput::Fallback, element: PhantomData }));
    logic.set_out_handler(0, Box::new(OrElseOut));
    Ok((logic, NotUsed))
  }
}
