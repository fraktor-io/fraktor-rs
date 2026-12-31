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

//! A manually driven stream on the graph interpreter, including its terminal signals.

use std::marker::PhantomData;
use std::sync::{Arc, Mutex};

use super::flow_bench::flow_between;
use fraktor_stream_kernel::kernel::{
  dsl::Flow,
  error::StreamError,
  interpreter::GraphInterpreter,
  shape::{InletId, OutletId},
  stage::{InHandler, OutHandler, StageContext},
  traversal::NotUsed,
};

pub(crate) const IN: InletId = InletId::new(0);
pub(crate) const OUT: OutletId = OutletId::new(0);

pub(crate) struct Signals<T> {
  pub(crate) values: Vec<T>,
  pub(crate) completed: bool,
  pub(crate) error: Option<String>,
  /// The error with which the input was cancelled.
  pub(crate) cancel_cause: Option<String>,
  /// The very error behind `error`, for a check of its instance.
  pub(crate) failure: Option<StreamError>,
}

struct Sink<T> {
  signals: Arc<Mutex<Signals<T>>>,
  auto_pull: bool,
}

impl<T: Send + 'static> InHandler for Sink<T> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let value = cx.grab::<T>(IN)?;
    self.signals.lock().unwrap().values.push(value);
    if self.auto_pull {
      cx.pull(IN).map_err(StreamError::from_protocol)
    } else {
      Ok(())
    }
  }

  fn on_upstream_finish(&mut self, _: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.signals.lock().unwrap().completed = true;
    Ok(())
  }

  fn on_upstream_failure(&mut self, _: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    let mut signals = self.signals.lock().unwrap();
    signals.error = Some(error.to_string());
    signals.failure = Some(error);
    Ok(())
  }
}

struct Source<T>(Arc<Mutex<Signals<T>>>);

impl<T: Send + 'static> OutHandler for Source<T> {
  fn on_pull(&mut self, _: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }

  fn on_downstream_finish(&mut self, cx: &mut StageContext<'_>, cause: Option<StreamError>) -> Result<(), StreamError> {
    self.0.lock().unwrap().cancel_cause = cause.as_ref().map(ToString::to_string);
    cx.cancel_stage(cause);
    Ok(())
  }
}

pub(crate) struct Probe<I, O> {
  pub(crate) graph: GraphInterpreter,
  pub(crate) sink: usize,
  pub(crate) signals: Arc<Mutex<Signals<O>>>,
  input: PhantomData<I>,
}

impl<I: Send + 'static, O: Send + 'static> Probe<I, O> {
  pub(crate) fn new(operator: &Flow<I, O, NotUsed>, auto_pull: bool) -> Self {
    let signals = Arc::new(Mutex::new(Signals {
      values: vec![],
      completed: false,
      error: None,
      cancel_cause: None,
      failure: None,
    }));
    let (cancelled, seen) = (signals.clone(), signals.clone());
    let (mut graph, sink) =
      flow_between(operator, move || Source(cancelled.clone()), move || Sink { signals: seen.clone(), auto_pull });
    graph.init();
    graph.execute(100);
    Self { graph, sink, signals, input: PhantomData }
  }

  pub(crate) fn request(&mut self) {
    self.graph.with_stage_context(self.sink, |cx| cx.pull(IN).unwrap()).unwrap();
    self.graph.execute(100);
  }

  pub(crate) fn push(&mut self, element: I) {
    self.graph.with_stage_context(0, |cx| cx.push(OUT, element).unwrap()).unwrap();
    self.graph.execute(100);
  }

  pub(crate) fn finish(&mut self) {
    self.graph.with_stage_context(0, |cx| cx.complete(OUT)).unwrap();
    self.graph.execute(100);
  }

  pub(crate) fn fail(&mut self, error: StreamError) {
    self.graph.with_stage_context(0, |cx| cx.fail(OUT, error)).unwrap();
    self.graph.execute(100);
  }

  pub(crate) fn pulled(&mut self) -> bool {
    self.graph.with_stage_context(0, |cx| cx.is_available_out(OUT)).unwrap_or(false)
  }
}
