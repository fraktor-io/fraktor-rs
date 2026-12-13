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

//! Sink collecting every element inside a `GraphDsl` (`Sink.seq`, #1891).

use std::sync::{Arc, Mutex};

use fraktor_stream_kernel::kernel::{
  error::StreamError,
  graph_ops::{GraphStage, Inlet},
  shape::InletId,
  stage::{InHandler, StageContext, StageLogic},
};

/// Sink stage that pulls continuously and records the elements and the terminal signal.
///
/// Clones share the recorded state, so keep a clone to read it after adding the sink.
pub struct GraphSeqSink<T> {
  elements: Arc<Mutex<Vec<T>>>,
  terminal: Arc<Mutex<Option<Result<(), String>>>>,
}

impl<T> GraphSeqSink<T> {
  /// Creates an empty collecting sink.
  #[must_use]
  pub fn new() -> Self {
    Self { elements: Arc::new(Mutex::new(Vec::new())), terminal: Arc::new(Mutex::new(None)) }
  }

  /// Returns the terminal signal: `Some(Ok(()))` on completion, `Some(Err(message))` on failure.
  #[must_use]
  pub fn terminal(&self) -> Option<Result<(), String>> {
    self.terminal.lock().unwrap_or_else(|e| e.into_inner()).clone()
  }
}

impl<T: Clone> GraphSeqSink<T> {
  /// Returns the elements received so far.
  #[must_use]
  pub fn elements(&self) -> Vec<T> {
    self.elements.lock().unwrap_or_else(|e| e.into_inner()).clone()
  }
}

impl<T> Clone for GraphSeqSink<T> {
  fn clone(&self) -> Self {
    Self { elements: self.elements.clone(), terminal: self.terminal.clone() }
  }
}

impl<T> Default for GraphSeqSink<T> {
  fn default() -> Self {
    Self::new()
  }
}

struct SeqSinkIn<T> {
  sink: GraphSeqSink<T>,
}

impl<T: Send + 'static> InHandler for SeqSinkIn<T> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let inlet = InletId::new(0);
    let element: T = cx.grab(inlet)?;
    self.sink.elements.lock().unwrap_or_else(|e| e.into_inner()).push(element);
    cx.pull(inlet).map_err(|error| StreamError::from_message(format!("seq sink pull: {error:?}")))
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    *self.sink.terminal.lock().unwrap_or_else(|e| e.into_inner()) = Some(Ok(()));
    cx.complete_stage();
    Ok(())
  }

  fn on_upstream_failure(&mut self, cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    *self.sink.terminal.lock().unwrap_or_else(|e| e.into_inner()) = Some(Err(error.to_string()));
    cx.fail_stage(error);
    Ok(())
  }
}

impl<T: Send + 'static> GraphStage for GraphSeqSink<T> {
  type Shape = Inlet<T>;

  fn inlet_count(&self) -> usize {
    1
  }

  fn outlet_count(&self) -> usize {
    0
  }

  fn shape(&self, stage: usize) -> Self::Shape {
    Inlet::new(stage, 0)
  }

  fn create_logic(self, in_connections: Vec<usize>, _out_connections: Vec<usize>) -> StageLogic {
    let mut logic = StageLogic::new(in_connections, Vec::new());
    logic.set_label("SeqSink");
    logic.set_pre_start(|cx| {
      cx.pull(InletId::new(0)).map_err(|error| StreamError::from_message(format!("seq sink pull: {error:?}")))
    });
    logic.set_in_handler(0, Box::new(SeqSinkIn { sink: self }));
    logic
  }
}
