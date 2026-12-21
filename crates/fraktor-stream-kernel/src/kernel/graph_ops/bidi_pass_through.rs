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

//! Pass-through stage for the two directions of a BidiFlow.

use alloc::{boxed::Box, vec::Vec};
use core::marker::PhantomData;

use fraktor_stream_kernel_domain::{graph_ops::BidiTermination, lifecycle::StageOutcome};

use super::{
  port_signals::{pull_inlet, push_element},
  GraphStage,
};
use crate::kernel::{
  error::StreamError,
  shape::{BidiShape, FlowShape, Inlet, InletId, Outlet, OutletId},
  stage::{CreateContext, InHandler, OutHandler, StageContext, StageLogic},
  traversal::NotUsed,
};

pub(crate) struct BidiPassThrough<I, O> {
  termination: BidiTermination,
  ports: PhantomData<fn(I) -> O>,
}

impl<I, O> BidiPassThrough<I, O> {
  pub(crate) const fn new(termination: BidiTermination) -> Self {
    Self { termination, ports: PhantomData }
  }
}

struct Channel<T> {
  index: usize,
  termination: BidiTermination,
  element: PhantomData<fn() -> T>,
}

impl<T> Channel<T> {
  const fn new(index: usize, termination: BidiTermination) -> Self {
    Self { index, termination, element: PhantomData }
  }
}

impl<T: Send + 'static> InHandler for Channel<T> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element = cx.grab::<T>(InletId::new(self.index))?;
    push_element(cx, OutletId::new(self.index), element)
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if self.termination.opposite(StageOutcome::Complete).is_some() {
      cx.complete_stage();
    } else {
      cx.complete(OutletId::new(self.index));
    }
    Ok(())
  }

  fn on_upstream_failure(&mut self, cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    if self.termination.opposite(StageOutcome::Fail).is_some() {
      cx.fail_stage(error);
    } else {
      cx.fail(OutletId::new(self.index), error);
    }
    Ok(())
  }
}

impl<T: Send + 'static> OutHandler for Channel<T> {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    pull_inlet(cx, InletId::new(self.index))
  }

  fn on_downstream_finish(&mut self, cx: &mut StageContext<'_>, cause: Option<StreamError>) -> Result<(), StreamError> {
    if self.termination.opposite(StageOutcome::Complete).is_some() {
      cx.cancel_stage(cause);
    } else {
      cx.cancel(InletId::new(self.index), cause);
    }
    Ok(())
  }
}

impl<I: Send + 'static, O: Send + 'static> GraphStage for BidiPassThrough<I, O> {
  type Shape = BidiShape<I, I, O, O>;
  type Mat = NotUsed;

  fn inlet_count(&self) -> usize {
    2
  }

  fn outlet_count(&self) -> usize {
    2
  }

  fn shape(&self, stage: usize) -> Self::Shape {
    BidiShape::new(
      FlowShape::new(Inlet::new(stage, 0), Outlet::new(stage, 0)),
      FlowShape::new(Inlet::new(stage, 1), Outlet::new(stage, 1)),
    )
  }

  fn create_logic_and_materialized_value(
    &self,
    in_connections: Vec<usize>,
    out_connections: Vec<usize>,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let mut logic = StageLogic::new(in_connections, out_connections);
    logic.set_label("BidiPassThrough");
    logic.set_cancellation_strategy(cx.inherited().effective_cancellation_strategy());
    logic.set_in_handler(0, Box::new(Channel::<I>::new(0, self.termination)));
    logic.set_in_handler(1, Box::new(Channel::<O>::new(1, self.termination)));
    logic.set_out_handler(0, Box::new(Channel::<I>::new(0, self.termination)));
    logic.set_out_handler(1, Box::new(Channel::<O>::new(1, self.termination)));
    Ok((logic, NotUsed))
  }
}
