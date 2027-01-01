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

//! Manually driven downstream probe usable inside a `GraphDsl` (`TestSink.probe`, #1891).

use std::{
  fmt,
  marker::PhantomData,
  sync::{Arc, Mutex},
};

use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;
use fraktor_stream_kernel::kernel::{
  error::StreamError,
  graph_ops::GraphStage,
  shape::Inlet,
  stage::{CreateContext, StageLogic},
  traversal::NotUsed,
};

use super::{GraphInterpreterSpecKit, InterpreterTestEvent};

/// Sink stage that records `OnNext` / `OnComplete` / `OnError` and is pulled by
/// [`GraphInterpreterSpecKit::request_downstream`].
pub struct GraphSinkProbe<T> {
  label: String,
  log: Arc<Mutex<DropOneByOne<Vec<InterpreterTestEvent>>>>,
  _marker: PhantomData<fn() -> T>,
}

impl<T> GraphSinkProbe<T> {
  /// Creates a probe named `label` recording into `log`.
  #[must_use]
  pub fn new(label: impl Into<String>, log: Arc<Mutex<DropOneByOne<Vec<InterpreterTestEvent>>>>) -> Self {
    Self { label: label.into(), log, _marker: PhantomData }
  }
}

impl<T: fmt::Debug + Send + 'static> GraphStage for GraphSinkProbe<T> {
  type Shape = Inlet<T>;
  type Mat = NotUsed;

  fn inlet_count(&self) -> usize {
    1
  }

  fn outlet_count(&self) -> usize {
    0
  }

  fn shape(&self, stage: usize) -> Self::Shape {
    Inlet::new(stage, 0)
  }

  fn create_logic_and_materialized_value(
    &self,
    in_connections: Vec<usize>,
    _out_connections: Vec<usize>,
    _cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    Ok((
      GraphInterpreterSpecKit::downstream_probe::<T>(self.label.clone(), in_connections[0], self.log.clone()),
      NotUsed,
    ))
  }
}
