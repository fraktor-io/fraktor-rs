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

//! `sliding` operator (`Ops.scala:891-946`).

use alloc::{boxed::Box, vec, vec::Vec};
use core::marker::PhantomData;

use crate::kernel::{
  buffer::ElementBuffer,
  error::StreamError,
  operators::{FlowStage, PullUpstreamOutHandler},
  shape::{InletId, OutletId},
  stage::{CreateContext, InHandler, StageContext, StageLogic},
  traversal::NotUsed,
};

const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);

/// Emits windows of `n` elements, each starting `step` elements after the previous one; a
/// non-empty window shorter than `n` left at upstream completion is emitted as well.
pub struct SlidingStage<T> {
  n: usize,
  step: usize,
  _element: PhantomData<fn() -> T>,
}

impl<T> Clone for SlidingStage<T> {
  fn clone(&self) -> Self {
    Self { n: self.n, step: self.step, _element: PhantomData }
  }
}

impl<T: Clone + Send + 'static> SlidingStage<T> {
  /// Creates a reusable `sliding(n, step)` operator.
  ///
  /// # Panics
  ///
  /// Panics when `n` or `step` is zero (`require(n > 0)`, `require(step > 0)`).
  #[must_use]
  pub fn new(n: usize, step: usize) -> Self {
    assert!(n > 0, "n must be greater than 0");
    assert!(step > 0, "step must be greater than 0");
    Self { n, step, _element: PhantomData }
  }
}

struct SlidingInHandler<T> {
  n: usize,
  step: usize,
  window: ElementBuffer<T>,
}

impl<T: Clone + Send + 'static> InHandler for SlidingInHandler<T> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let elem = cx.grab::<T>(IN)?;
    self.window.push_back(elem);
    let full = if self.window.len() <= self.n {
      self.window.len() == self.n
    } else if self.step <= self.n {
      self.window.release_front(self.step);
      self.window.len() == self.n
    } else {
      if self.window.len() == self.step {
        self.window.clear();
      }
      false
    };
    if full {
      cx.push(OUT, self.window.iter().cloned().collect::<Vec<_>>()).map_err(StreamError::from_protocol)
    } else {
      cx.pull(IN).map_err(StreamError::from_protocol)
    }
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if !self.window.is_empty() && self.window.len() < self.n {
      cx.emit(OUT, self.window.take_all()).map_err(StreamError::from_protocol)?;
    }
    cx.complete_stage();
    Ok(())
  }
}

impl<T: Clone + Send + 'static> FlowStage for SlidingStage<T> {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    out_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let mut logic = StageLogic::new(vec![in_conn], vec![out_conn]);
    logic.set_label("sliding");
    logic.set_attributes(cx.inherited());
    logic
      .set_in_handler(0, Box::new(SlidingInHandler::<T> { n: self.n, step: self.step, window: ElementBuffer::new() }));
    logic.set_out_handler(0, Box::new(PullUpstreamOutHandler));
    Ok((logic, NotUsed))
  }
}
