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

//! The operator `FailedConcat` (`FailedConcat.scala:34-60`).

use alloc::{boxed::Box, vec};
use core::marker::PhantomData;

use crate::kernel::{
  error::StreamError,
  operators::{FlowStage, TypedFlowStage},
  stage::{CreateContext, InOutHandler, StageContext, StageLogic},
  traversal::NotUsed,
};

/// Fails when the stream starts, as `FailedSource` does, and does not wait for the upstream to complete.
pub(crate) struct FailedConcat<T> {
  failure: StreamError,
  _element: PhantomData<fn(T)>,
}

impl<T> FailedConcat<T> {
  pub(crate) const fn new(failure: StreamError) -> Self {
    Self { failure, _element: PhantomData }
  }
}

struct FailedConcatHandler {
  failure: StreamError,
}

/// The stage is over before an element or a demand reaches it.
impl InOutHandler for FailedConcatHandler {
  fn pre_start(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.fail_stage(self.failure.clone());
    Ok(())
  }

  fn on_push(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }

  fn on_pull(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }
}

impl<T: Send + 'static> TypedFlowStage for FailedConcat<T> {
  type In = T;
  type Out = T;
}

impl<T: Send + 'static> FlowStage for FailedConcat<T> {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    out_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let mut logic = StageLogic::new(vec![in_conn], vec![out_conn]);
    logic.set_label("FailedConcat");
    logic.set_attributes(cx.inherited());
    logic.set_in_out_handler(Box::new(FailedConcatHandler { failure: self.failure.clone() }));
    Ok((logic, NotUsed))
  }
}
