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

//! The operator `take` (`Ops.scala:353-377`).

use alloc::{boxed::Box, vec};
use core::marker::PhantomData;

use fraktor_stream_domain::counting::ElementsLeft;

use crate::kernel::{
  error::StreamError,
  operators::{FlowStage, TypedFlowStage},
  shape::{InletId, OutletId},
  stage::{CreateContext, InOutHandler, StageContext, StageLogic},
  traversal::NotUsed,
};

const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);

/// Emits the first `count` elements, and completes together with the last of them.
///
/// For a count of zero or less it completes at the first demand and never asks its upstream.
pub(crate) struct TakeStage<T> {
  count: i64,
  _element: PhantomData<fn(T)>,
}

impl<T> TakeStage<T> {
  pub(crate) const fn new(count: i64) -> Self {
    Self { count, _element: PhantomData }
  }
}

struct TakeHandler<T> {
  left: ElementsLeft,
  _element: PhantomData<fn(T)>,
}

impl<T: Send + 'static> InOutHandler for TakeHandler<T> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element = cx.grab::<T>(IN)?;
    if self.left.count_one() {
      cx.push(OUT, element).map_err(StreamError::from_protocol)?;
    }
    if self.left.is_empty() {
      cx.complete_stage();
    }
    Ok(())
  }

  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if self.left.is_empty() {
      cx.complete_stage();
      return Ok(());
    }
    cx.pull(IN).map_err(StreamError::from_protocol)
  }
}

impl<T: Send + 'static> TypedFlowStage for TakeStage<T> {
  type In = T;
  type Out = T;
}

impl<T: Send + 'static> FlowStage for TakeStage<T> {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    out_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let mut logic = StageLogic::new(vec![in_conn], vec![out_conn]);
    logic.set_label("take");
    logic.set_attributes(cx.inherited());
    logic.set_in_out_handler(Box::new(TakeHandler::<T> { left: ElementsLeft::new(self.count), _element: PhantomData }));
    Ok((logic, NotUsed))
  }
}
