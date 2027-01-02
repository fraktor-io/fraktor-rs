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

//! `doOnCancel` operator
//! (`stream/src/main/scala/org/apache/pekko/stream/impl/fusing/DoOnCancel.scala:33-59`).

use alloc::{boxed::Box, vec};
use core::marker::PhantomData;

use super::FlowStage;
use crate::kernel::{
  attributes::Attributes,
  error::StreamError,
  shape::{InletId, OutletId},
  stage::{CreateContext, InHandler, OutHandler, StageContext, StageLogic},
  sync::Arc,
  traversal::NotUsed,
};

type BoxedCancelFn = Box<dyn Fn(Option<&StreamError>, bool) + Send + Sync>;
type CancelFn = Arc<dyn Fn(Option<&StreamError>, bool) + Send + Sync>;

/// Calls a procedure once when downstream cancels, telling whether the cancellation was normal.
///
/// `None` as the cause means `NoMoreElementsNeeded`. The stage always finishes even when the
/// procedure fails (`DoOnCancel.scala:49-55`).
pub struct DoOnCancelStage<T> {
  f: CancelFn,
  attributes: Attributes,
  _element: PhantomData<fn() -> T>,
}

impl<T> Clone for DoOnCancelStage<T> {
  fn clone(&self) -> Self {
    Self { f: self.f.clone(), attributes: self.attributes.clone(), _element: PhantomData }
  }
}

impl<T: Send + 'static> DoOnCancelStage<T> {
  /// Creates a reusable `doOnCancel(f)` operator.
  #[must_use]
  pub fn new(f: impl Fn(Option<&StreamError>, bool) + Send + Sync + 'static) -> Self {
    let boxed: BoxedCancelFn = Box::new(f);
    Self { f: Arc::from(boxed), attributes: Attributes::none(), _element: PhantomData }
  }

  /// Adds `attributes` to this operator.
  #[must_use]
  pub fn with_attributes(mut self, attributes: Attributes) -> Self {
    self.attributes = self.attributes.and(&attributes);
    self
  }
}

struct PassThroughInHandler<T> {
  _element: PhantomData<fn() -> T>,
}

impl<T: Send + 'static> InHandler for PassThroughInHandler<T> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let elem = cx.grab_boxed::<T>(InletId::new(0))?;
    cx.push_any(OutletId::new(0), elem).map_err(StreamError::from_protocol)
  }
}

struct DoOnCancelOutHandler {
  f: CancelFn,
}

impl OutHandler for DoOnCancelOutHandler {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.pull(InletId::new(0)).map_err(StreamError::from_protocol)
  }

  fn on_downstream_finish(&mut self, cx: &mut StageContext<'_>, cause: Option<StreamError>) -> Result<(), StreamError> {
    let normal = StageContext::cancel_cause_kind(cause.as_ref()).is_normal_cancellation();
    let f = &self.f;
    let outcome = StreamError::catching(|| f(cause.as_ref(), normal));
    cx.cancel_stage(cause);
    outcome
  }
}

impl<T: Send + 'static> FlowStage for DoOnCancelStage<T> {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    out_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let effective = cx.inherited().and(&self.attributes);
    let mut logic = StageLogic::new(vec![in_conn], vec![out_conn]);
    logic.set_label("doOnCancel");
    logic.set_attributes(&effective);
    logic.set_in_handler(0, Box::new(PassThroughInHandler::<T> { _element: PhantomData }));
    logic.set_out_handler(0, Box::new(DoOnCancelOutHandler { f: self.f.clone() }));
    Ok((logic, NotUsed))
  }
}
