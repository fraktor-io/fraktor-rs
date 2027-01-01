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

use fraktor_stream_domain::supervision::SupervisionOutcome;

use super::{FlowStage, TypedFlowStage};
use crate::kernel::{
  attributes::Attributes,
  buffer::release,
  error::StreamError,
  shape::{InletId, OutletId},
  stage::{CreateContext, InOutHandler, StageContext, StageLogic},
  supervision::SupervisionDecider,
  sync::Arc,
  traversal::NotUsed,
};

const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);

/// The function of the user, without a catch of its own.
enum MapKind<In, Out> {
  Plain(Arc<dyn Fn(In) -> Out + Send + Sync>),
  Fallible(Arc<dyn Fn(In) -> Result<Out, StreamError> + Send + Sync>),
}

impl<In, Out> Clone for MapKind<In, Out> {
  fn clone(&self) -> Self {
    match self {
      | Self::Plain(f) => Self::Plain(f.clone()),
      | Self::Fallible(f) => Self::Fallible(f.clone()),
    }
  }
}

impl<In, Out> MapKind<In, Out> {
  fn apply(&self, elem: In) -> Result<Out, StreamError> {
    match self {
      | Self::Plain(f) => Ok(f(elem)),
      | Self::Fallible(f) => f(elem),
    }
  }
}

/// Reusable operator that applies a function to each element; failures go through the supervision
/// decider.
///
/// `new` keeps the Pekko signature and routes panics to the decider;
/// `try_new` routes `Err` through the same decider path on every host.
pub struct MapStage<In, Out> {
  f: MapKind<In, Out>,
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
    let boxed: Box<dyn Fn(In) -> Out + Send + Sync> = Box::new(f);
    Self { f: MapKind::Plain(Arc::from(boxed)), attributes: Attributes::none() }
  }

  /// Creates a reusable `try_map` operator whose `Err` is supervised like a thrown exception.
  #[must_use]
  pub fn try_new<E>(f: impl Fn(In) -> Result<Out, E> + Send + Sync + 'static) -> Self
  where
    E: Error + Send + Sync + 'static,
  {
    let boxed: Box<dyn Fn(In) -> Result<Out, StreamError> + Send + Sync> =
      Box::new(move |elem| f(elem).map_err(StreamError::from_error));
    Self { f: MapKind::Fallible(Arc::from(boxed)), attributes: Attributes::none() }
  }

  /// Creates a reusable `map` operator whose function may return `None`.
  ///
  /// `None` stands for Pekko's `null` element: `push` rejects it (`GraphStage.scala:879-887`) and the
  /// stage supervises the failure like one of the function (`Ops.scala:72-81`).
  #[must_use]
  pub fn new_optional(f: impl Fn(In) -> Option<Out> + Send + Sync + 'static) -> Self {
    let boxed: Box<dyn Fn(In) -> Result<Out, StreamError> + Send + Sync> =
      Box::new(move |elem| f(elem).ok_or_else(StreamError::element_must_not_be_null));
    Self { f: MapKind::Fallible(Arc::from(boxed)), attributes: Attributes::none() }
  }

  /// Adds `attributes` (for example a supervision strategy) to this operator.
  #[must_use]
  pub fn with_attributes(mut self, attributes: Attributes) -> Self {
    self.attributes = self.attributes.and(&attributes);
    self
  }
}

struct MapHandler<In, Out> {
  f: MapKind<In, Out>,
  decider: SupervisionDecider,
  /// False when the decider always stops: then a panic goes to the interpreter, which fails the stage.
  catches_panics: bool,
}

impl<In: Send + 'static, Out: Send + 'static> InOutHandler for MapHandler<In, Out> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let elem = cx.grab::<In>(IN)?;
    let mapped = if self.catches_panics {
      StreamError::catching(|| self.f.apply(elem)).unwrap_or_else(Err)
    } else {
      self.f.apply(elem)
    };
    match mapped {
      | Ok(value) => cx.push(OUT, value).map_err(StreamError::from_protocol),
      // Caught here, because a panic that unwinds drops the error, whose destructor may panic too.
      | Err(error) => match StreamError::catching(|| self.decider.resolve_outcome(&error)) {
        | Ok(SupervisionOutcome::FailStage) => {
          cx.fail_stage(error);
          Ok(())
        },
        | Ok(SupervisionOutcome::DropAndPull | SupervisionOutcome::ResetAndPull) => {
          release(error);
          cx.pull(IN).map_err(StreamError::from_protocol)
        },
        | Err(decider_panic) => {
          release(error);
          Err(decider_panic)
        },
      },
    }
  }

  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.pull(IN).map_err(StreamError::from_protocol)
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
    logic.set_attributes(&effective);
    let catches_panics = !decider.is_stopping();
    logic.set_silent_stop_on_push(!catches_panics);
    logic.set_in_out_handler(Box::new(MapHandler { f: self.f.clone(), decider, catches_panics }));
    Ok((logic, NotUsed))
  }
}
