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

//! The supervised operator `collectFirst` (`CollectFirst.scala:35-79`).

use super::{PartialFunction, SupervisedPartial};
use crate::kernel::{
  error::StreamError,
  operators::{FlowStage, TypedFlowStage},
  shape::{InletId, OutletId},
  stage::{CreateContext, InOutHandler, StageContext, StageLogic},
  traversal::NotUsed,
};

const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);

/// Emits the first answer of a partial function and completes with it. Until then it asks for another element.
pub(crate) struct CollectFirstStage<In, Out> {
  partial: PartialFunction<In, Out>,
}

impl<In: Send + 'static, Out: Send + 'static> CollectFirstStage<In, Out> {
  pub(crate) fn new(partial: impl Fn(In) -> Result<Option<Out>, StreamError> + Send + Sync + 'static) -> Self {
    Self { partial: PartialFunction::new(partial) }
  }
}

struct CollectFirstHandler<In, Out> {
  partial: SupervisedPartial<In, Out>,
}

impl<In: Send + 'static, Out: Send + 'static> InOutHandler for CollectFirstHandler<In, Out> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.partial.on_push(IN, cx, |cx, answer| match answer {
      | Some(value) => {
        cx.push(OUT, value).map_err(StreamError::from_protocol)?;
        cx.complete_stage();
        Ok(())
      },
      | None => cx.pull(IN).map_err(StreamError::from_protocol),
    })
  }

  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.pull(IN).map_err(StreamError::from_protocol)
  }
}

impl<In: Send + 'static, Out: Send + 'static> TypedFlowStage for CollectFirstStage<In, Out> {
  type In = In;
  type Out = Out;
}

impl<In: Send + 'static, Out: Send + 'static> FlowStage for CollectFirstStage<In, Out> {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    out_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let logic = self.partial.logic("collectFirst", (in_conn, out_conn), cx, |partial| CollectFirstHandler { partial });
    Ok((logic, NotUsed))
  }
}
