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

//! The operator `SingleConcat` (`SingleConcat.scala:34-56`).

use alloc::{boxed::Box, vec};

use super::presented_source::ElementFactory;
use crate::kernel::{
  error::StreamError,
  operators::{FlowStage, TypedFlowStage},
  shape::{InletId, OutletId},
  stage::{CreateContext, InOutHandler, StageContext, StageLogic},
  traversal::NotUsed,
};

const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);

/// Passes the upstream on, and emits one more element when it has completed.
pub(crate) struct SingleConcat<T> {
  element: ElementFactory<T>,
}

impl<T> SingleConcat<T> {
  pub(crate) const fn new(element: ElementFactory<T>) -> Self {
    Self { element }
  }
}

struct SingleConcatHandler<T> {
  element: ElementFactory<T>,
}

impl<T: Send + 'static> InOutHandler for SingleConcatHandler<T> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element = cx.grab_boxed::<T>(IN)?;
    cx.push_any(OUT, element).map_err(StreamError::from_protocol)
  }

  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.pull(IN).map_err(StreamError::from_protocol)
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element = StreamError::catching(|| (self.element)())?;
    cx.emit_and_then(OUT, element, |cx| {
      cx.complete_stage();
      Ok(())
    })
  }
}

impl<T: Send + 'static> TypedFlowStage for SingleConcat<T> {
  type In = T;
  type Out = T;
}

impl<T: Send + 'static> FlowStage for SingleConcat<T> {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    out_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let mut logic = StageLogic::new(vec![in_conn], vec![out_conn]);
    logic.set_label("SingleConcat");
    logic.set_attributes(cx.inherited());
    logic.set_in_out_handler(Box::new(SingleConcatHandler { element: self.element.clone() }));
    Ok((logic, NotUsed))
  }
}
