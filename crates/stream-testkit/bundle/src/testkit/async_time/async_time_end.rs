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

//! One end of the graph around a probed flow.

use fraktor_stream_kernel::kernel::{
  error::StreamError,
  graph_ops::GraphStage,
  stage::{CreateContext, StageLogic},
  traversal::NotUsed,
};

/// The stage of a probe, with either one inlet or one outlet.
pub(crate) struct AsyncTimeEnd<S> {
  inlets: usize,
  shape: fn(usize) -> S,
  logic: Box<dyn Fn(usize) -> StageLogic + Send + Sync>,
}

impl<S> AsyncTimeEnd<S> {
  /// Creates the stage whose logic `logic` builds for its only connection.
  pub(crate) fn new(
    inlets: usize,
    shape: fn(usize) -> S,
    logic: impl Fn(usize) -> StageLogic + Send + Sync + 'static,
  ) -> Self {
    Self { inlets, shape, logic: Box::new(logic) }
  }
}

impl<S: 'static> GraphStage for AsyncTimeEnd<S> {
  type Mat = NotUsed;
  type Shape = S;

  fn inlet_count(&self) -> usize {
    self.inlets
  }

  fn outlet_count(&self) -> usize {
    1 - self.inlets
  }

  fn shape(&self, stage: usize) -> S {
    (self.shape)(stage)
  }

  fn create_logic_and_materialized_value(
    &self,
    in_connections: Vec<usize>,
    out_connections: Vec<usize>,
    _cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, NotUsed), StreamError> {
    let connection = in_connections.first().or(out_connections.first()).copied();
    let connection = connection.ok_or_else(|| StreamError::from_message("the end of a probe has no connection"))?;
    Ok(((self.logic)(connection), NotUsed))
  }
}
