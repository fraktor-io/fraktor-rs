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

//! Source emitting a fixed list on demand inside a `GraphDsl` (`Source(List(...))`, #1891).

use std::collections::VecDeque;

use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;
use fraktor_stream_kernel::kernel::{
  error::StreamError,
  graph_ops::GraphStage,
  shape::{Outlet, OutletId},
  stage::{CreateContext, OutHandler, StageContext, StageLogic},
  traversal::NotUsed,
};

/// Source stage that pushes the next element on each pull and completes after the last one.
pub struct GraphVecSource<T> {
  elements: DropOneByOne<VecDeque<T>>,
}

impl<T> GraphVecSource<T> {
  /// Creates a source emitting `elements` in order.
  #[must_use]
  pub fn new(elements: impl IntoIterator<Item = T>) -> Self {
    Self { elements: DropOneByOne(VecDeque::from_iter(elements)) }
  }
}

struct VecSourceOut<T> {
  elements: DropOneByOne<VecDeque<T>>,
}

impl<T: Send + 'static> OutHandler for VecSourceOut<T> {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let outlet = OutletId::new(0);
    if let Some(element) = self.elements.pop_front() {
      cx.push(outlet, element).map_err(|error| StreamError::from_message(format!("vec source push: {error:?}")))?;
    }
    if self.elements.is_empty() {
      cx.complete(outlet);
    }
    Ok(())
  }
}

impl<T: Clone + Send + Sync + 'static> GraphStage for GraphVecSource<T> {
  type Shape = Outlet<T>;
  type Mat = NotUsed;

  fn inlet_count(&self) -> usize {
    0
  }

  fn outlet_count(&self) -> usize {
    1
  }

  fn shape(&self, stage: usize) -> Self::Shape {
    Outlet::new(stage, 0)
  }

  fn create_logic_and_materialized_value(
    &self,
    _in_connections: Vec<usize>,
    out_connections: Vec<usize>,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let empty = self.elements.is_empty();
    let mut logic = StageLogic::new(Vec::new(), out_connections);
    logic.set_label("VecSource");
    logic.set_attributes(cx.inherited());
    if empty {
      logic.set_pre_start(|cx| {
        cx.complete(OutletId::new(0));
        Ok(())
      });
    }
    logic.set_out_handler(0, Box::new(VecSourceOut { elements: self.elements.clone() }));
    Ok((logic, NotUsed))
  }
}
