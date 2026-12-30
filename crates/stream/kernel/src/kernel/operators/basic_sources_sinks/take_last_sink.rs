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

//! Reusable `Sink.takeLast` (`Sinks.scala:141-188`).

use alloc::{boxed::Box, collections::VecDeque, vec, vec::Vec};
use core::marker::PhantomData;

use super::SinkValue;
use crate::kernel::{
  error::StreamError,
  operators::SinkStage,
  shape::InletId,
  stage::{CreateContext, InHandler, StageContext, StageLogic},
};

/// Retains at most the last `n` elements of the stream and materializes them on completion.
///
/// As in Pekko, the stage does not hear of an abrupt stop. If its actor stops while the upstream in the same
/// island has not ended, the materialized value never completes. A publisher in front of the island fails it.
pub struct TakeLastSink<T> {
  limit: usize,
  _element: PhantomData<fn(T)>,
}

impl<T> Clone for TakeLastSink<T> {
  fn clone(&self) -> Self {
    Self { limit: self.limit, _element: PhantomData }
  }
}

impl<T> TakeLastSink<T> {
  /// Creates a reusable `Sink.takeLast(limit)`.
  #[must_use]
  pub const fn new(limit: usize) -> Self {
    Self { limit, _element: PhantomData }
  }

  /// Returns the maximum number of trailing elements retained.
  #[must_use]
  pub const fn limit(&self) -> usize {
    self.limit
  }
}

struct TakeLastInHandler<T> {
  limit: usize,
  buffer: VecDeque<T>,
  result: SinkValue<Vec<T>>,
}

impl<T: Send + 'static> InHandler for TakeLastInHandler<T> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let elem = cx.grab::<T>(InletId::new(0))?;
    if self.buffer.len() == self.limit {
      drop(self.buffer.pop_front());
    }
    self.buffer.push_back(elem);
    cx.pull(InletId::new(0)).map_err(StreamError::from_protocol)
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let items: Vec<T> = self.buffer.drain(..).collect();
    self.result.complete(Ok(items));
    cx.complete_stage();
    Ok(())
  }

  fn on_upstream_failure(&mut self, cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    self.buffer.clear();
    self.result.complete(Err(error.clone()));
    cx.fail_stage(error);
    Ok(())
  }
}

impl<T: Send + 'static> SinkStage for TakeLastSink<T> {
  type Mat = SinkValue<Vec<T>>;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    if self.limit == 0 {
      return Err(StreamError::from_message("requirement failed: n must be greater than 0"));
    }
    let result = SinkValue::new();
    let mut logic = StageLogic::new(vec![in_conn], Vec::new());
    logic.set_label("takeLastSink");
    logic.set_attributes(cx.inherited());
    logic.set_pre_start(|stage_cx| stage_cx.pull(InletId::new(0)).map_err(StreamError::from_protocol));
    logic.set_in_handler(
      0,
      Box::new(TakeLastInHandler { limit: self.limit, buffer: VecDeque::new(), result: result.clone() }),
    );
    Ok((logic, result))
  }
}
