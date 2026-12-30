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

//! The supervised operator `collect` (`Ops.scala:231-274`).

use crate::kernel::{
  error::StreamError,
  operators::{
    collect::{PartialFunction, SupervisedPartial},
    FlowStage, TypedFlowStage,
  },
  shape::{InletId, OutletId},
  stage::{CreateContext, InOutHandler, StageContext, StageLogic},
  traversal::NotUsed,
};

const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);

/// Emits what a partial function answers, and asks for another element when it is not defined for one.
pub(crate) struct CollectStage<In, Out> {
  partial: PartialFunction<In, Out>,
}

impl<In: Send + 'static, Out: Send + 'static> CollectStage<In, Out> {
  pub(crate) fn new(partial: impl Fn(In) -> Result<Option<Out>, StreamError> + Send + Sync + 'static) -> Self {
    Self { partial: PartialFunction::new(partial) }
  }
}

struct CollectHandler<In, Out> {
  partial: SupervisedPartial<In, Out>,
}

impl<In: Send + 'static, Out: Send + 'static> InOutHandler for CollectHandler<In, Out> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.partial.on_push(IN, cx, |cx, answer| {
      match answer {
        | Some(value) => cx.push(OUT, value),
        | None => cx.pull(IN),
      }
      .map_err(StreamError::from_protocol)
    })
  }

  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.pull(IN).map_err(StreamError::from_protocol)
  }
}

impl<In: Send + 'static, Out: Send + 'static> TypedFlowStage for CollectStage<In, Out> {
  type In = In;
  type Out = Out;
}

impl<In: Send + 'static, Out: Send + 'static> FlowStage for CollectStage<In, Out> {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    out_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let logic = self.partial.logic("collect", (in_conn, out_conn), cx, |partial| CollectHandler { partial });
    Ok((logic, NotUsed))
  }
}
