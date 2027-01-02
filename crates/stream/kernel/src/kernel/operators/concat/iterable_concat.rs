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

//! The operator `IterableConcat`
//! (`stream/src/main/scala/org/apache/pekko/stream/impl/IterableConcat.scala:37-108`).

use alloc::{boxed::Box, vec};

use fraktor_stream_domain::lifecycle::IteratorCompletion;

use super::presented_source::{ElementIter, ElementIterFactory};
use crate::kernel::{
  error::StreamError,
  operators::{FlowStage, TypedFlowStage},
  shape::{InletId, OutletId},
  stage::{CreateContext, InOutHandler, StageContext, StageLogic},
  supervision::{SupervisionDecider, SupervisionRuling},
  traversal::NotUsed,
};

#[cfg(test)]
#[path = "iterable_concat_test.rs"]
mod tests;

const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);

/// Passes the upstream on, and emits the elements of an iterator when it has completed. The iterator is
/// created for the first of its elements.
///
/// The supervision strategy decides about a panic of the iterator, as it does in a source of its own.
///
/// `Restart` begins again with a new iterator for the same demand. An iterator that always panics at its first
/// element therefore never lets the stage go on. Pekko calls itself there until its stack is full.
pub(crate) struct IterableConcat<T> {
  create: ElementIterFactory<T>,
}

impl<T> IterableConcat<T> {
  pub(crate) const fn new(create: ElementIterFactory<T>) -> Self {
    Self { create }
  }
}

struct IterableConcatHandler<T> {
  create: ElementIterFactory<T>,
  elements: Option<ElementIter<T>>,
  decider: SupervisionDecider,
  iterating: bool,
}

impl<T: Send + 'static> IterableConcatHandler<T> {
  fn created(&self) -> Result<ElementIter<T>, StreamError> {
    StreamError::catching(|| (self.create)())
  }

  /// `tryPushNextOrComplete` (`IterableConcat.scala:67-82`) with a demand.
  fn push_next_or_complete(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if self.elements.is_none() {
      self.create_elements(cx)?;
    }
    while let Some(elements) = &mut self.elements {
      match StreamError::catching(|| elements.next()) {
        | Ok(Some(element)) => {
          cx.push(OUT, element).map_err(StreamError::from_protocol)?;
          // A hint is optional. A failed probe leaves exhaustion unknown until the next pull.
          let upper = StreamError::catching(|| elements.size_hint().1).unwrap_or(None);
          if IteratorCompletion::after_push(upper) == IteratorCompletion::Complete {
            cx.complete_stage();
          }
          break;
        },
        | Ok(None) => {
          cx.complete_stage();
          break;
        },
        | Err(error) => match self.decider.rule(error)? {
          | SupervisionRuling::Fail(error) => {
            cx.fail_stage(error);
            break;
          },
          | SupervisionRuling::Resume => {},
          | SupervisionRuling::Restart => self.elements = Some(self.created()?),
        },
      }
    }
    Ok(())
  }

  /// Creates the first iterator, or ends the stage without one (`handleIteratorCreationFailure`,
  /// `IterableConcat.scala:84-94`).
  fn create_elements(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let created = match self.created() {
      | Err(error) => match self.decider.rule(error)? {
        | SupervisionRuling::Fail(error) => Err(error),
        | SupervisionRuling::Resume => {
          cx.complete_stage();
          return Ok(());
        },
        | SupervisionRuling::Restart => self.created(),
      },
      | created => created,
    };
    match created {
      | Ok(elements) => self.elements = Some(elements),
      | Err(error) => cx.fail_stage(error),
    }
    Ok(())
  }
}

impl<T: Send + 'static> InOutHandler for IterableConcatHandler<T> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element = cx.grab_boxed::<T>(IN)?;
    cx.push_any(OUT, element).map_err(StreamError::from_protocol)
  }

  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if self.iterating {
      return self.push_next_or_complete(cx);
    }
    cx.pull(IN).map_err(StreamError::from_protocol)
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.iterating = true;
    if cx.is_available_out(OUT) {
      self.push_next_or_complete(cx)?;
    }
    Ok(())
  }
}

impl<T: Send + 'static> TypedFlowStage for IterableConcat<T> {
  type In = T;
  type Out = T;
}

impl<T: Send + 'static> FlowStage for IterableConcat<T> {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    out_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let mut logic = StageLogic::new(vec![in_conn], vec![out_conn]);
    logic.set_label("IterableConcat");
    logic.set_attributes(cx.inherited());
    logic.set_in_out_handler(Box::new(IterableConcatHandler {
      create: self.create.clone(),
      elements: None,
      decider: cx.inherited().supervision_decider(),
      iterating: false,
    }));
    Ok((logic, NotUsed))
  }
}
