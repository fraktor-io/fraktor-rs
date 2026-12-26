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

//! The stage that runs one operator of a context flow.

use alloc::{boxed::Box, vec};
use core::marker::PhantomData;

use fraktor_stream_kernel_domain::supervision::SupervisionOutcome;

use super::{protocol_failure, ContextOperator, ContextStep};
use crate::kernel::{
  error::StreamError,
  operators::{FlowStage, SharedCore, TypedFlowStage},
  shape::{InletId, OutletId},
  stage::{CreateContext, InHandler, OutHandler, StageContext, StageLogic},
  supervision::SupervisionDecider,
  traversal::NotUsed,
};

const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);

/// A reusable stage from `I` to `T` that runs a new operator in each materialization.
pub(crate) struct ContextStage<F, I, T> {
  name: &'static str,
  make: F,
  _elements: PhantomData<fn(I) -> T>,
}

impl<F, I, T> ContextStage<F, I, T> {
  /// Creates the stage of the operators that `make` returns.
  pub(crate) const fn new(name: &'static str, make: F) -> Self {
    Self { name, make, _elements: PhantomData }
  }
}

struct ContextHandler<Op, I, T> {
  core: SharedCore<Op>,
  decider: SupervisionDecider,
  _elements: PhantomData<fn(I) -> T>,
}

impl<Op, I, T> Clone for ContextHandler<Op, I, T> {
  fn clone(&self) -> Self {
    Self { core: self.core.clone(), decider: self.decider.clone(), _elements: PhantomData }
  }
}

/// Returns whether `error` lets the operator go on without the failed element
/// (`Supervision.Resume`, `Supervision.Restart`).
fn survives<I, T>(
  operator: &mut impl ContextOperator<I, T>,
  decider: &SupervisionDecider,
  error: &StreamError,
) -> bool {
  match decider.resolve_outcome(error) {
    | SupervisionOutcome::FailStage => return false,
    | SupervisionOutcome::DropAndPull => {},
    | SupervisionOutcome::ResetAndPull => operator.restart(),
  }
  true
}

fn emit<I, T: Send + 'static>(
  operator: &mut impl ContextOperator<I, T>,
  cx: &mut StageContext<'_>,
  value: T,
) -> Result<(), StreamError> {
  cx.push(OUT, value).map_err(protocol_failure)?;
  if cx.is_closed_in(IN) && !operator.has_next() {
    cx.complete_stage();
  }
  Ok(())
}

impl<Op: ContextOperator<I, T>, I: Send + 'static, T: Send + 'static> InHandler for ContextHandler<Op, I, T> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element: I = cx.grab(IN)?;
    self.core.run(|operator| {
      let step = match operator.push(element) {
        | Ok(step) => step,
        | Err(error) if survives(operator, &self.decider, &error) => ContextStep::Skip,
        | Err(error) => ContextStep::Fail(error),
      };
      match step {
        | ContextStep::Emit(value) => emit(operator, cx, value)?,
        | ContextStep::Skip if cx.is_closed_in(IN) => {},
        | ContextStep::Skip => cx.pull(IN).map_err(protocol_failure)?,
        | ContextStep::EmitAndFinish(value) => {
          cx.push(OUT, value).map_err(protocol_failure)?;
          cx.complete_stage();
        },
        | ContextStep::Finish => cx.complete_stage(),
        | ContextStep::Fail(error) => cx.fail_stage(error),
      }
      Ok(())
    })
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.core.run(|operator| {
      if let Some(rest) = operator.finish() {
        cx.push(OUT, rest).map_err(protocol_failure)?;
      }
      if !operator.has_next() {
        cx.complete_stage();
      }
      Ok(())
    })
  }
}

impl<Op: ContextOperator<I, T>, I: Send + 'static, T: Send + 'static> OutHandler for ContextHandler<Op, I, T> {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.core.run(|operator| {
      match operator.next() {
        | Ok(Some(value)) => return emit(operator, cx, value),
        | Err(error) if !survives(operator, &self.decider, &error) => {
          cx.fail_stage(error);
          return Ok(());
        },
        | Ok(None) | Err(_) => {},
      }
      if !operator.wants_input() || cx.is_closed_in(IN) {
        cx.complete_stage();
        return Ok(());
      }
      cx.pull(IN).map_err(protocol_failure)
    })
  }
}

impl<F, Op, I, T> FlowStage for ContextStage<F, I, T>
where
  F: Fn() -> Op + Send + Sync + 'static,
  Op: ContextOperator<I, T> + 'static,
  I: Send + 'static,
  T: Send + 'static,
{
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    out_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let decider = cx.inherited().supervision_decider();
    let handler = ContextHandler::<Op, I, T> {
      core: SharedCore::new((self.make)(), self.name),
      decider: decider.clone(),
      _elements: PhantomData,
    };
    let mut logic = StageLogic::new(vec![in_conn], vec![out_conn]);
    logic.set_label(self.name);
    logic.set_supervision_decider(decider);
    logic.set_attributes(cx.inherited());
    logic.set_in_handler(IN.index(), Box::new(handler.clone()));
    logic.set_out_handler(OUT.index(), Box::new(handler));
    Ok((logic, NotUsed))
  }
}

impl<F, Op, I, T> TypedFlowStage for ContextStage<F, I, T>
where
  F: Fn() -> Op + Send + Sync + 'static,
  Op: ContextOperator<I, T> + 'static,
  I: Send + 'static,
  T: Send + 'static,
{
  type In = I;
  type Out = T;
}
