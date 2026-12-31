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

//! Reusable `Sink.count` (`Sink.scala:279`, `CountSink.scala:30-66`).

use alloc::{boxed::Box, vec, vec::Vec};
use core::marker::PhantomData;

use crate::kernel::{
  attributes::Attributes,
  error::StreamError,
  operators::{basic_sources_sinks::SinkValue, SinkStage},
  shape::InletId,
  stage::{CreateContext, InHandler, StageContext, StageLogic},
};

/// Counts all incoming elements until upstream terminates and materializes the total count.
///
/// The materialized value fails with the upstream error if the stream fails, or with an
/// [`AbruptStageTerminationError`](crate::kernel::error::AbruptStageTerminationError) if the
/// materializer shuts down before completion.
pub struct CountSink<T> {
  _element: PhantomData<fn(T)>,
}

impl<T> Clone for CountSink<T> {
  fn clone(&self) -> Self {
    Self { _element: PhantomData }
  }
}

impl<T> Default for CountSink<T> {
  fn default() -> Self {
    Self::new()
  }
}

impl<T> CountSink<T> {
  /// Creates a reusable `Sink.count` stage.
  #[must_use]
  pub const fn new() -> Self {
    Self { _element: PhantomData }
  }
}

struct CountInHandler<T> {
  result: SinkValue<i64>,
  counter: i64,
  _element: PhantomData<fn(T)>,
}

impl<T: Send + 'static> InHandler for CountInHandler<T> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element = cx.grab::<T>(InletId::new(0))?;
    StreamError::run_cleanup(move || element);
    self.counter = self.counter.wrapping_add(1);
    cx.pull(InletId::new(0)).map_err(StreamError::from_protocol)
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.result.complete(Ok(self.counter));
    cx.complete_stage();
    Ok(())
  }

  fn on_upstream_failure(&mut self, cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    self.result.complete(Err(error.clone()));
    cx.fail_stage(error);
    Ok(())
  }
}

impl<T: Send + 'static> SinkStage for CountSink<T> {
  type Mat = SinkValue<i64>;

  fn initial_attributes(&self) -> Attributes {
    Attributes::name("countSink")
  }

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let result = SinkValue::new();
    let stop_result = result.clone();
    let mut logic = StageLogic::new(vec![in_conn], Vec::new());
    logic.set_label("countSink");
    logic.set_attributes(cx.inherited());
    logic.set_pre_start(|stage_cx| stage_cx.pull(InletId::new(0)).map_err(StreamError::from_protocol));
    logic.set_post_stop(move || stop_result.abort("countSink"));
    logic
      .set_in_handler(0, Box::new(CountInHandler::<T> { result: result.clone(), counter: 0, _element: PhantomData }));
    Ok((logic, result))
  }
}
