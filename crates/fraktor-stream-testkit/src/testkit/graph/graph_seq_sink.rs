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

//! Reusable sink collecting every element inside a `GraphDsl` (`Sink.seq`).

use std::marker::PhantomData;

use fraktor_stream_kernel::kernel::{
  error::StreamError,
  graph_ops::{GraphStage, Inlet},
  shape::InletId,
  stage::{CreateContext, InHandler, StageContext, StageLogic},
};

use super::harness::GraphSeqResult;

/// Reusable sink stage blueprint that materializes a fresh [`GraphSeqResult`] on every
/// materialization (`Sink.seq`).
pub struct GraphSeqSink<T> {
  _element: PhantomData<fn() -> T>,
}

impl<T> Clone for GraphSeqSink<T> {
  fn clone(&self) -> Self {
    *self
  }
}

impl<T> Copy for GraphSeqSink<T> {}

impl<T> GraphSeqSink<T> {
  /// Creates a reusable collecting sink blueprint.
  #[must_use]
  pub const fn new() -> Self {
    Self { _element: PhantomData }
  }
}

impl<T> Default for GraphSeqSink<T> {
  fn default() -> Self {
    Self::new()
  }
}

struct SeqSinkIn<T> {
  result: GraphSeqResult<T>,
}

impl<T: Send + 'static> InHandler for SeqSinkIn<T> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let inlet = InletId::new(0);
    let element: T = cx.grab(inlet)?;
    self.result.push(element);
    cx.pull(inlet).map_err(|error| StreamError::from_message(format!("seq sink pull: {error:?}")))
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.result.set_terminal(Ok(()));
    cx.complete_stage();
    Ok(())
  }

  fn on_upstream_failure(&mut self, cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    self.result.set_terminal(Err(error.to_string()));
    cx.fail_stage(error);
    Ok(())
  }
}

impl<T: Send + 'static> GraphStage for GraphSeqSink<T> {
  type Shape = Inlet<T>;
  type Mat = GraphSeqResult<T>;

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
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let result = GraphSeqResult::new();
    let mut logic = StageLogic::new(in_connections, Vec::new());
    logic.set_label("SeqSink");
    logic.set_cancellation_strategy(cx.inherited().effective_cancellation_strategy());
    logic.set_pre_start(|cx| {
      cx.pull(InletId::new(0)).map_err(|error| StreamError::from_message(format!("seq sink pull: {error:?}")))
    });
    logic.set_in_handler(0, Box::new(SeqSinkIn { result: result.clone() }));
    Ok((logic, result))
  }
}
