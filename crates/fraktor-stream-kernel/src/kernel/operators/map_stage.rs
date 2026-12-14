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

//! Reusable supervised `map` / `try_map` operator (`Ops.scala:60-85`, design §2.3).

use alloc::{boxed::Box, vec};
use core::error::Error;

use fraktor_stream_kernel_domain::supervision::SupervisionOutcome;

use super::{FlowStage, PullUpstreamOutHandler, TypedFlowStage};
use crate::kernel::{
  attributes::Attributes,
  error::StreamError,
  shape::{InletId, OutletId},
  stage::{CreateContext, InHandler, StageContext, StageLogic},
  supervision::SupervisionDecider,
  sync::Arc,
  traversal::NotUsed,
};

type MapFn<In, Out> = Arc<dyn Fn(In) -> Result<Out, StreamError> + Send + Sync>;

/// Reusable operator that applies a function to each element; failures go through the supervision
/// decider.
///
/// `new` keeps the Pekko signature and routes panics through `ExecutionHost::catch`;
/// `try_new` routes `Err` through the same decider path on every host.
pub struct MapStage<In, Out> {
  f: MapFn<In, Out>,
  attributes: Attributes,
}

impl<In, Out> Clone for MapStage<In, Out> {
  fn clone(&self) -> Self {
    Self { f: self.f.clone(), attributes: self.attributes.clone() }
  }
}

impl<In: Send + 'static, Out: Send + 'static> MapStage<In, Out> {
  /// Creates a reusable `map` operator (`Flow.map`).
  #[must_use]
  pub fn new(f: impl Fn(In) -> Out + Send + Sync + 'static) -> Self {
    let boxed: Box<dyn Fn(In) -> Result<Out, StreamError> + Send + Sync> =
      Box::new(move |elem| StreamError::catching(|| f(elem)));
    Self { f: Arc::from(boxed), attributes: Attributes::none() }
  }

  /// Creates a reusable `try_map` operator whose `Err` is supervised like a thrown exception.
  #[must_use]
  pub fn try_new<E>(f: impl Fn(In) -> Result<Out, E> + Send + Sync + 'static) -> Self
  where
    E: Error + Send + Sync + 'static,
  {
    let boxed: Box<dyn Fn(In) -> Result<Out, StreamError> + Send + Sync> =
      Box::new(move |elem| match StreamError::catching(|| f(elem)) {
        | Ok(Ok(value)) => Ok(value),
        | Ok(Err(error)) => Err(StreamError::from_error(error)),
        | Err(panic) => Err(panic),
      });
    Self { f: Arc::from(boxed), attributes: Attributes::none() }
  }

  /// Adds `attributes` (for example a supervision strategy) to this operator.
  #[must_use]
  pub fn with_attributes(mut self, attributes: Attributes) -> Self {
    self.attributes = self.attributes.and(&attributes);
    self
  }
}

struct MapInHandler<In, Out> {
  f: MapFn<In, Out>,
  decider: SupervisionDecider,
}

impl<In: Send + 'static, Out: Send + 'static> InHandler for MapInHandler<In, Out> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let elem = cx.grab::<In>(InletId::new(0))?;
    match (self.f)(elem) {
      | Ok(value) => cx.push(OutletId::new(0), value).map_err(StreamError::from_protocol),
      | Err(error) => match self.decider.resolve_outcome(&error) {
        | SupervisionOutcome::FailStage => {
          cx.fail_stage(error);
          Ok(())
        },
        | SupervisionOutcome::DropAndPull | SupervisionOutcome::ResetAndPull => {
          cx.pull(InletId::new(0)).map_err(StreamError::from_protocol)
        },
      },
    }
  }
}

impl<In: Send + 'static, Out: Send + 'static> TypedFlowStage for MapStage<In, Out> {
  type In = In;
  type Out = Out;
}

impl<In: Send + 'static, Out: Send + 'static> FlowStage for MapStage<In, Out> {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    out_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let effective = cx.inherited().and(&self.attributes);
    let decider = effective.supervision_decider();
    let mut logic = StageLogic::new(vec![in_conn], vec![out_conn]);
    logic.set_label("map");
    logic.set_supervision_decider(decider.clone());
    logic.set_cancellation_strategy(effective.effective_cancellation_strategy());
    logic.set_in_handler(0, Box::new(MapInHandler { f: self.f.clone(), decider }));
    logic.set_out_handler(0, Box::new(PullUpstreamOutHandler));
    Ok((logic, NotUsed))
  }
}
