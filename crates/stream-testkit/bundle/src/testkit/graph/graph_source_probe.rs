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

//! Manually driven upstream probe usable inside a `GraphDsl` (`TestSource.probe`, #1891).

use std::{
  marker::PhantomData,
  sync::{Arc, Mutex},
};

use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;
use fraktor_stream_kernel::kernel::{
  error::StreamError,
  graph_ops::GraphStage,
  shape::Outlet,
  stage::{CreateContext, StageLogic},
  traversal::NotUsed,
};

use super::{GraphInterpreterSpecKit, InterpreterTestEvent};

/// Source stage that records `RequestOne` / `Cancel` and is pushed by
/// [`GraphInterpreterSpecKit::push_upstream`].
pub struct GraphSourceProbe<T> {
  label: String,
  log: Arc<Mutex<DropOneByOne<Vec<InterpreterTestEvent>>>>,
  _marker: PhantomData<fn() -> T>,
}

impl<T> GraphSourceProbe<T> {
  /// Creates a probe named `label` recording into `log`.
  #[must_use]
  pub fn new(label: impl Into<String>, log: Arc<Mutex<DropOneByOne<Vec<InterpreterTestEvent>>>>) -> Self {
    Self { label: label.into(), log, _marker: PhantomData }
  }
}

impl<T: Send + 'static> GraphStage for GraphSourceProbe<T> {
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
    _cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    Ok((GraphInterpreterSpecKit::upstream_probe(self.label.clone(), out_connections[0], self.log.clone()), NotUsed))
  }
}
