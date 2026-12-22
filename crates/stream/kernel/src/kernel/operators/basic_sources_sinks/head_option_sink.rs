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

//! Reusable `Sink.headOption` (`Sinks.scala:189-229`).

use alloc::{boxed::Box, vec, vec::Vec};
use core::marker::PhantomData;

use super::SinkValue;
use crate::kernel::{
  error::StreamError,
  operators::SinkStage,
  shape::InletId,
  stage::{CreateContext, InHandler, StageContext, StageLogic},
};

/// Materializes `Some(first)` and cancels upstream, or `None` when the upstream completes empty.
pub struct HeadOptionSink<T> {
  _element: PhantomData<fn(T)>,
}

impl<T> Clone for HeadOptionSink<T> {
  fn clone(&self) -> Self {
    Self { _element: PhantomData }
  }
}

impl<T> Default for HeadOptionSink<T> {
  fn default() -> Self {
    Self::new()
  }
}

impl<T> HeadOptionSink<T> {
  /// Creates a reusable `Sink.headOption`.
  #[must_use]
  pub const fn new() -> Self {
    Self { _element: PhantomData }
  }
}

struct HeadOptionInHandler<T> {
  result: SinkValue<Option<T>>,
}

impl<T: Send + 'static> InHandler for HeadOptionInHandler<T> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let elem = cx.grab::<T>(InletId::new(0))?;
    self.result.complete(Ok(Some(elem)));
    cx.complete_stage();
    Ok(())
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.result.complete(Ok(None));
    cx.complete_stage();
    Ok(())
  }

  fn on_upstream_failure(&mut self, cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    self.result.complete(Err(error.clone()));
    cx.fail_stage(error);
    Ok(())
  }
}

impl<T: Send + 'static> SinkStage for HeadOptionSink<T> {
  type Mat = SinkValue<Option<T>>;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let result = SinkValue::new();
    let stop_result = result.clone();
    let mut logic = StageLogic::new(vec![in_conn], Vec::new());
    logic.set_label("headOptionSink");
    logic.set_cancellation_strategy(cx.inherited().effective_cancellation_strategy());
    logic.set_pre_start(|stage_cx| stage_cx.pull(InletId::new(0)).map_err(StreamError::from_protocol));
    logic.set_post_stop(move || stop_result.abort("headOptionSink"));
    logic.set_in_handler(0, Box::new(HeadOptionInHandler { result: result.clone() }));
    Ok((logic, result))
  }
}
