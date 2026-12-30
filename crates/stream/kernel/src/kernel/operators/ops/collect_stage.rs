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

use alloc::{boxed::Box, vec};

use fraktor_stream_domain::supervision::SupervisionOutcome;

use crate::kernel::{
  error::StreamError,
  operators::{FlowStage, TypedFlowStage},
  shape::{InletId, OutletId},
  stage::{CreateContext, InOutHandler, StageContext, StageLogic},
  supervision::SupervisionDecider,
  sync::Arc,
  traversal::NotUsed,
};

const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);

/// The partial function of the user: `Ok(None)` for an element that it is not defined for.
type Partial<In, Out> = Arc<dyn Fn(In) -> Result<Option<Out>, StreamError> + Send + Sync>;

/// Emits what a partial function answers, and asks for another element when it is not defined for one.
pub(crate) struct CollectStage<In, Out> {
  partial: Partial<In, Out>,
}

impl<In: Send + 'static, Out: Send + 'static> CollectStage<In, Out> {
  pub(crate) fn new(partial: impl Fn(In) -> Result<Option<Out>, StreamError> + Send + Sync + 'static) -> Self {
    let boxed: Box<dyn Fn(In) -> Result<Option<Out>, StreamError> + Send + Sync> = Box::new(partial);
    Self { partial: Arc::from(boxed) }
  }
}

struct CollectHandler<In, Out> {
  partial: Partial<In, Out>,
  decider: SupervisionDecider,
  /// False when the decider always stops: then a panic goes to the interpreter, which fails the stage.
  catches_panics: bool,
}

impl<In: Send + 'static, Out: Send + 'static> InOutHandler for CollectHandler<In, Out> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element = cx.grab::<In>(IN)?;
    let collected = if self.catches_panics {
      StreamError::catching(|| (self.partial)(element)).unwrap_or_else(Err)
    } else {
      (self.partial)(element)
    };
    match collected {
      | Ok(Some(value)) => cx.push(OUT, value).map_err(StreamError::from_protocol),
      | Ok(None) => cx.pull(IN).map_err(StreamError::from_protocol),
      | Err(error) => match self.decider.resolve_outcome(&error) {
        | SupervisionOutcome::FailStage => {
          cx.fail_stage(error);
          Ok(())
        },
        | SupervisionOutcome::DropAndPull | SupervisionOutcome::ResetAndPull => {
          cx.pull(IN).map_err(StreamError::from_protocol)
        },
      },
    }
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
    let decider = cx.inherited().supervision_decider();
    let mut logic = StageLogic::new(vec![in_conn], vec![out_conn]);
    logic.set_label("collect");
    logic.set_supervision_decider(decider.clone());
    logic.set_attributes(cx.inherited());
    let catches_panics = !decider.is_stopping();
    logic.set_silent_stop_on_push(!catches_panics);
    logic.set_in_out_handler(Box::new(CollectHandler { partial: self.partial.clone(), decider, catches_panics }));
    Ok((logic, NotUsed))
  }
}
