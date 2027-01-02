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

//! `IterableSource`
//! (`stream/src/main/scala/org/apache/pekko/stream/impl/fusing/IterableSource.scala:33-81`).

use alloc::vec::Vec;

use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;
use fraktor_stream_domain::graph_ops::PortName;

use crate::kernel::{
  error::StreamError,
  graph_ops::GraphStage,
  operators::{recover::RecoverSource, SourceStage},
  shape::Outlet,
  stage::{CreateContext, StageLogic},
  sync::Arc,
  traversal::NotUsed,
};

/// Emits elements that are there already, and completes with the last one.
pub struct IterableSource<T> {
  elements: Arc<DropOneByOne<Vec<T>>>,
  source: RecoverSource<T>,
}

impl<T: Clone + Send + Sync + 'static> IterableSource<T> {
  /// Creates the source of `elements`.
  #[must_use]
  pub fn new(elements: Vec<T>) -> Self {
    let elements = Arc::new(DropOneByOne(elements));
    Self { source: RecoverSource::from_shared(elements.clone()), elements }
  }
}

impl<T> IterableSource<T> {
  /// Returns the source that runs this stage.
  pub(crate) const fn source(&self) -> &RecoverSource<T> {
    &self.source
  }

  /// Returns the elements in their order.
  #[must_use]
  pub fn elements(&self) -> &[T] {
    &self.elements
  }
}

impl<T: Send + Sync + 'static> GraphStage for IterableSource<T> {
  type Mat = NotUsed;
  type Shape = Outlet<T>;

  fn inlet_count(&self) -> usize {
    0
  }

  fn outlet_count(&self) -> usize {
    1
  }

  fn outlet_name(&self, _port: usize) -> PortName {
    PortName::new("IterableSource", "out")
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
    let (mut logic, mat) = self.source.create_logic_and_materialized_value(out_connections[0], cx)?;
    logic.set_label("iterableSource");
    Ok((logic, mat))
  }
}
