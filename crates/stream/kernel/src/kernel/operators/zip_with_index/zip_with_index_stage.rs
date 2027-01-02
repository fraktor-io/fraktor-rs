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

//! The operator `zipWithIndex`
//! (`stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ZipWithIndex.scala:30-46`).

use alloc::{boxed::Box, vec};
use core::marker::PhantomData;

use fraktor_stream_domain::counting::ElementIndex;

use crate::kernel::{
  error::StreamError,
  operators::{FlowStage, TypedFlowStage},
  shape::{InletId, OutletId},
  stage::{CreateContext, InOutHandler, StageContext, StageLogic},
  traversal::NotUsed,
};

const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);

/// Pairs each element with its index, which starts at zero in each materialization.
pub(crate) struct ZipWithIndexStage<T> {
  _element: PhantomData<fn(T)>,
}

impl<T> ZipWithIndexStage<T> {
  pub(crate) const fn new() -> Self {
    Self { _element: PhantomData }
  }
}

struct ZipWithIndexHandler<T> {
  index: ElementIndex,
  _element: PhantomData<fn(T)>,
}

impl<T: Send + 'static> InOutHandler for ZipWithIndexHandler<T> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element = cx.grab::<T>(IN)?;
    cx.push(OUT, (element, self.index.advance())).map_err(StreamError::from_protocol)
  }

  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.pull(IN).map_err(StreamError::from_protocol)
  }
}

impl<T: Send + 'static> TypedFlowStage for ZipWithIndexStage<T> {
  type In = T;
  type Out = (T, i64);
}

impl<T: Send + 'static> FlowStage for ZipWithIndexStage<T> {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    out_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let mut logic = StageLogic::new(vec![in_conn], vec![out_conn]);
    logic.set_label("zipWithIndex");
    logic.set_attributes(cx.inherited());
    logic.set_in_out_handler(Box::new(ZipWithIndexHandler::<T> { index: ElementIndex::new(), _element: PhantomData }));
    Ok((logic, NotUsed))
  }
}
