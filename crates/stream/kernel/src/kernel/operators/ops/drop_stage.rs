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

//! The operator `drop` (`Ops.scala:382-402`).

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

/// Drops the first `count` elements, none for a count of zero or less.
pub(crate) struct DropStage<T> {
  count: i64,
  _element: PhantomData<fn(T)>,
}

impl<T> DropStage<T> {
  pub(crate) const fn new(count: i64) -> Self {
    Self { count, _element: PhantomData }
  }
}

struct DropHandler<T> {
  left: ElementsLeft,
  _element: PhantomData<fn(T)>,
}

impl<T: Send + 'static> InOutHandler for DropHandler<T> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element = cx.grab::<T>(IN)?;
    if self.left.count_one() {
      cx.pull(IN).map_err(StreamError::from_protocol)
    } else {
      cx.push(OUT, element).map_err(StreamError::from_protocol)
    }
  }

  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.pull(IN).map_err(StreamError::from_protocol)
  }
}

impl<T: Send + 'static> TypedFlowStage for DropStage<T> {
  type In = T;
  type Out = T;
}

impl<T: Send + 'static> FlowStage for DropStage<T> {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    out_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let mut logic = StageLogic::new(vec![in_conn], vec![out_conn]);
    logic.set_label("drop");
    logic.set_attributes(cx.inherited());
    logic.set_in_out_handler(Box::new(DropHandler::<T> { left: ElementsLeft::new(self.count), _element: PhantomData }));
    Ok((logic, NotUsed))
  }
}
