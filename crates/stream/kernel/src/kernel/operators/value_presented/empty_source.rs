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

//! `EmptySource` (`EmptySource.scala:24-39`).

use alloc::vec::Vec;

use fraktor_stream_domain::graph_ops::PortName;

use crate::kernel::{
  error::StreamError,
  graph_ops::{GraphFragment, GraphStage},
  operators::{recover::RecoverSource, SourceStage},
  shape::Outlet,
  stage::{CreateContext, StageLogic},
  traversal::NotUsed,
};

/// Completes at once.
///
/// Pekko has one `EmptySource` object, so only [`graph`](Self::graph) gives this stage.
pub struct EmptySource<T> {
  source: RecoverSource<T>,
}

impl<T: Send + 'static> EmptySource<T> {
  /// Returns the graph of this stage alone, which is the empty source itself
  /// ([`TraversalBuilder::is_empty_source`](crate::kernel::traversal::TraversalBuilder::is_empty_source)).
  #[must_use]
  pub fn graph() -> GraphFragment<Outlet<T>, NotUsed> {
    GraphFragment::from_stage(Self { source: RecoverSource::empty() }).into_empty_source()
  }
}

impl<T: Send + 'static> GraphStage for EmptySource<T> {
  type Mat = NotUsed;
  type Shape = Outlet<T>;

  fn inlet_count(&self) -> usize {
    0
  }

  fn outlet_count(&self) -> usize {
    1
  }

  fn outlet_name(&self, _port: usize) -> PortName {
    PortName::new("EmptySource", "out")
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
    logic.set_label("emptySource");
    Ok((logic, mat))
  }
}
