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

//! `SingleSource` (`GraphStages.scala:285-300`).

use alloc::vec::Vec;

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

/// Emits one element and completes.
pub struct SingleSource<T> {
  elem: Arc<T>,
  source: RecoverSource<T>,
}

impl<T: Clone + Send + Sync + 'static> SingleSource<T> {
  /// Creates the source of `elem`.
  #[must_use]
  pub fn new(elem: T) -> Self {
    let elem = Arc::new(elem);
    Self { source: RecoverSource::single_shared(elem.clone()), elem }
  }
}

impl<T> SingleSource<T> {
  /// Returns the source that runs this stage.
  pub(crate) const fn source(&self) -> &RecoverSource<T> {
    &self.source
  }

  /// Returns the element.
  #[must_use]
  pub fn elem(&self) -> &T {
    &self.elem
  }
}

impl<T: Send + Sync + 'static> GraphStage for SingleSource<T> {
  type Mat = NotUsed;
  type Shape = Outlet<T>;

  fn inlet_count(&self) -> usize {
    0
  }

  fn outlet_count(&self) -> usize {
    1
  }

  fn outlet_name(&self, _port: usize) -> PortName {
    PortName::new("single", "out")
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
    logic.set_label("singleSource");
    Ok((logic, mat))
  }
}
