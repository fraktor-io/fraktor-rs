// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// contributor license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright ownership.
// The ASF licenses this file to You under the Apache License, Version 2.0
// (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
//    http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The operator `FailedConcat`
//! (`stream/src/main/scala/org/apache/pekko/stream/impl/FailedConcat.scala:34-60`).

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
