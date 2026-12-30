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
use core::any::Any;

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

impl<In: Into<Box<dyn Any + Send>> + Send + 'static, Out: Send + 'static> CollectStage<In, Out> {
  /// The partial function of `collectType`, `{ case tag(c) => c }` (`Flow.scala:1822-1823`).
  pub(crate) fn of_type() -> Self {
    Self::new(|element| Ok(instance_of(element)))
  }
}

/// Answers `element` as a `T` if it is one: as it is, as an `Any`, or as the value that the `Any` holds.
///
/// The first two are the supertypes of the value, which `ClassTag.unapply` accepts too.
fn instance_of<E: Into<Box<dyn Any + Send>> + 'static, T: 'static>(element: E) -> Option<T> {
  let mut element = Some(element);
  take_as(&mut element).or_else(|| {
    let mut erased = Some(element.take()?.into());
    take_as(&mut erased).or_else(|| erased.take()?.downcast().ok().map(|value| *value))
  })
}

/// Takes the value out of `slot` if `T` is its static type.
fn take_as<V: 'static, T: 'static>(slot: &mut Option<V>) -> Option<T> {
  let slot: &mut dyn Any = slot;
  slot.downcast_mut::<Option<T>>()?.take()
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
