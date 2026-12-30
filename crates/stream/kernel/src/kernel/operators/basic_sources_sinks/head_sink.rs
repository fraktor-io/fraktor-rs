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

//! Reusable `Sink.head` (`Sink.scala:195-200`, `Sinks.scala:189-222`).

use alloc::{boxed::Box, vec, vec::Vec};
use core::marker::PhantomData;

use super::SinkValue;
use crate::kernel::{
  error::{NoSuchElementError, StreamError},
  operators::SinkStage,
  shape::InletId,
  stage::{CreateContext, InHandler, StageContext, StageLogic},
};

/// Materializes the first element of the stream and cancels upstream.
///
/// The value fails with a [`NoSuchElementError`] if the stream completes without an element, and with the error
/// of the stream if it fails.
pub struct HeadSink<T> {
  _element: PhantomData<fn(T)>,
}

impl<T> Clone for HeadSink<T> {
  fn clone(&self) -> Self {
    Self { _element: PhantomData }
  }
}

impl<T> Default for HeadSink<T> {
  fn default() -> Self {
    Self::new()
  }
}

impl<T> HeadSink<T> {
  /// Creates a reusable `Sink.head`.
  #[must_use]
  pub const fn new() -> Self {
    Self { _element: PhantomData }
  }
}

struct HeadInHandler<T> {
  result: SinkValue<T>,
}

impl<T: Send + 'static> InHandler for HeadInHandler<T> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let elem = cx.grab::<T>(InletId::new(0))?;
    self.result.complete(Ok(elem));
    cx.complete_stage();
    Ok(())
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.result.complete(Err(StreamError::from_error(NoSuchElementError::new("head of empty stream"))));
    cx.complete_stage();
    Ok(())
  }

  fn on_upstream_failure(&mut self, cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    self.result.complete(Err(error.clone()));
    cx.fail_stage(error);
    Ok(())
  }
}

impl<T: Send + 'static> SinkStage for HeadSink<T> {
  type Mat = SinkValue<T>;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let result = SinkValue::new();
    let stop_result = result.clone();
    let mut logic = StageLogic::new(vec![in_conn], Vec::new());
    logic.set_label("headSink");
    logic.set_attributes(cx.inherited());
    logic.set_pre_start(|stage_cx| stage_cx.pull(InletId::new(0)).map_err(StreamError::from_protocol));
    logic.set_post_stop(move || stop_result.abort("headSink"));
    logic.set_in_handler(0, Box::new(HeadInHandler { result: result.clone() }));
    Ok((logic, result))
  }
}
