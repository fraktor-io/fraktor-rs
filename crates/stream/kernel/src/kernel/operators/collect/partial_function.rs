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

//! The partial function that a `collect` operator is built with (`Ops.scala:231`).

use alloc::{boxed::Box, vec};

use super::SupervisedPartial;
use crate::kernel::{
  error::StreamError,
  stage::{CreateContext, InOutHandler, StageLogic},
  sync::Arc,
};

type Apply<In, Out> = dyn Fn(In) -> Result<Option<Out>, StreamError> + Send + Sync;

/// A partial function of the user: `Ok(None)` for an element that it is not defined for.
pub(crate) struct PartialFunction<In, Out> {
  apply: Arc<Apply<In, Out>>,
}

impl<In: Send + 'static, Out: Send + 'static> PartialFunction<In, Out> {
  pub(crate) fn new(apply: impl Fn(In) -> Result<Option<Out>, StreamError> + Send + Sync + 'static) -> Self {
    let boxed: Box<Apply<In, Out>> = Box::new(apply);
    Self { apply: Arc::from(boxed) }
  }

  /// Calls the function without supervision.
  pub(super) fn apply(&self, element: In) -> Result<Option<Out>, StreamError> {
    (self.apply)(element)
  }

  /// Creates the logic of an operator called `label`, whose `handler` gets the function under the inherited
  /// supervision strategy.
  pub(crate) fn logic<H: InOutHandler + 'static>(
    &self,
    label: &'static str,
    connections: (usize, usize),
    cx: &CreateContext<'_>,
    handler: impl FnOnce(SupervisedPartial<In, Out>) -> H,
  ) -> StageLogic {
    let decider = cx.inherited().supervision_decider();
    let catches_panics = !decider.is_stopping();
    let mut logic = StageLogic::new(vec![connections.0], vec![connections.1]);
    logic.set_label(label);
    logic.set_supervision_decider(decider.clone());
    logic.set_attributes(cx.inherited());
    logic.set_silent_stop_on_push(!catches_panics);
    let partial = SupervisedPartial::new(Self { apply: self.apply.clone() }, decider, catches_panics);
    logic.set_in_out_handler(Box::new(handler(partial)));
    logic
  }
}
