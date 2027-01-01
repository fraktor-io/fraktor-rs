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

//! Reusable supervised `takeWhile` operator (`Ops.scala:148-182`).

use alloc::{boxed::Box, vec};
use core::error::Error;

use fraktor_stream_domain::lifecycle::TakeWhileStep;

use super::{FlowStage, TypedFlowStage};
use crate::kernel::{
  attributes::Attributes,
  buffer::release,
  error::StreamError,
  shape::{InletId, OutletId},
  stage::{CreateContext, InOutHandler, StageContext, StageLogic},
  supervision::{SupervisionDecider, SupervisionRuling},
  sync::Arc,
  traversal::NotUsed,
};

const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);

type PredicateFn<T> = dyn Fn(&T) -> Result<bool, StreamError> + Send + Sync;

/// Reusable operator that emits elements while a predicate holds and completes at the first element
/// that it refuses, which is emitted as well if `inclusive`.
///
/// A failure of the predicate goes through the supervision decider. The operator has no state, so
/// `Restart` drops the element and goes on as `Resume` does (`Ops.scala:169-175`).
pub struct TakeWhileStage<T> {
  predicate: Arc<PredicateFn<T>>,
  inclusive: bool,
  attributes: Attributes,
}

impl<T> Clone for TakeWhileStage<T> {
  fn clone(&self) -> Self {
    Self { predicate: self.predicate.clone(), inclusive: self.inclusive, attributes: self.attributes.clone() }
  }
}

impl<T: Send + 'static> TakeWhileStage<T> {
  /// Creates a reusable `takeWhile` operator, whose predicate fails by a panic.
  #[must_use]
  pub fn new(predicate: impl Fn(&T) -> bool + Send + Sync + 'static, inclusive: bool) -> Self {
    Self::from_predicate(Box::new(move |element| Ok(predicate(element))), inclusive)
  }

  /// Creates a reusable `takeWhile` operator, whose predicate fails by an `Err` as well. It is
  /// supervised like a thrown exception.
  #[must_use]
  pub fn try_new<E: Error + Send + Sync + 'static>(
    predicate: impl Fn(&T) -> Result<bool, E> + Send + Sync + 'static,
    inclusive: bool,
  ) -> Self {
    Self::from_predicate(Box::new(move |element| predicate(element).map_err(StreamError::from_error)), inclusive)
  }

  fn from_predicate(predicate: Box<PredicateFn<T>>, inclusive: bool) -> Self {
    Self { predicate: Arc::from(predicate), inclusive, attributes: Attributes::none() }
  }

  /// Adds `attributes` (for example a supervision strategy) to this operator.
  #[must_use]
  pub fn with_attributes(mut self, attributes: Attributes) -> Self {
    self.attributes = self.attributes.and(&attributes);
    self
  }
}

struct TakeWhileHandler<T> {
  predicate: Arc<PredicateFn<T>>,
  inclusive: bool,
  decider: SupervisionDecider,
  /// False when the decider always stops: then a panic goes to the interpreter, which fails the stage.
  catches_panics: bool,
}

impl<T: Send + 'static> InOutHandler for TakeWhileHandler<T> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element = cx.grab::<T>(IN)?;
    let holds = if self.catches_panics {
      StreamError::catching(|| (self.predicate)(&element)).unwrap_or_else(Err)
    } else {
      (self.predicate)(&element)
    };
    match holds.map(|holds| TakeWhileStep::of(holds, self.inclusive)) {
      | Ok(TakeWhileStep::Emit) => cx.push(OUT, element).map_err(StreamError::from_protocol)?,
      | Ok(TakeWhileStep::EmitAndComplete) => {
        cx.push(OUT, element).map_err(StreamError::from_protocol)?;
        cx.complete_stage();
      },
      | Ok(TakeWhileStep::Complete) => {
        release(element);
        cx.complete_stage();
      },
      | Err(error) => {
        release(element);
        match self.decider.rule(error)? {
          | SupervisionRuling::Fail(error) => cx.fail_stage(error),
          | SupervisionRuling::Resume | SupervisionRuling::Restart => {
            cx.pull(IN).map_err(StreamError::from_protocol)?
          },
        }
      },
    }
    Ok(())
  }

  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.pull(IN).map_err(StreamError::from_protocol)
  }
}

impl<T: Send + 'static> TypedFlowStage for TakeWhileStage<T> {
  type In = T;
  type Out = T;
}

impl<T: Send + 'static> FlowStage for TakeWhileStage<T> {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    out_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let effective = cx.inherited().and(&self.attributes);
    let decider = effective.supervision_decider();
    let catches_panics = !decider.is_stopping();
    let mut logic = StageLogic::new(vec![in_conn], vec![out_conn]);
    logic.set_label("takeWhile");
    logic.set_supervision_decider(decider.clone());
    logic.set_attributes(&effective);
    logic.set_silent_stop_on_push(!catches_panics);
    let (predicate, inclusive) = (self.predicate.clone(), self.inclusive);
    logic.set_in_out_handler(Box::new(TakeWhileHandler { predicate, inclusive, decider, catches_panics }));
    Ok((logic, NotUsed))
  }
}
